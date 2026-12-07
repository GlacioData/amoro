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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.PaimonActions;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LegacyProcessFactoryBridge;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.OptimizingPlanResult;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableOptimizingPlanner;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.process.EngineType;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessFactory;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.RecoverProcessFailedException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.table.FormatPendingInput;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.table.health.TableHealthDetails;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.lang.reflect.Constructor;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/** Unit tests for {@link LegacyProcessFactoryBridge} and {@link TableFormat} compatibility. */
public class TestLegacyProcessFactoryBridge {

  @Test
  void retainsUnlimitedInputSentinelsInPlanContext() {
    StubTable table = new StubTable(TableFormat.PAIMON, "42", 1000L);
    StubTableRuntime runtime =
        new StubTableRuntime(
            ServerTableIdentifier.of(22L, "cat", "db", "unlimited", TableFormat.PAIMON), table);
    ActionDescriptor action =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    for (long unlimited : new long[] {-1, 0}) {
      assertEquals(
          unlimited,
          ActionPlanContext.builder(runtime, action)
              .maxInputSizePerThread(unlimited)
              .build()
              .getMaxInputSizePerThread());
    }
  }

  @Test
  void planWithoutPinUsesUnknownRetentionOrder() {
    StubTable table = new StubTable(TableFormat.PAIMON, "42", 1000L);
    StubTableRuntime runtime =
        new StubTableRuntime(
            ServerTableIdentifier.of(22L, "cat", "db", "unpinned", TableFormat.PAIMON), table);
    StubPlanner planner =
        new StubPlanner(
            true,
            OptimizingType.MAJOR,
            42L,
            Collections.singletonList(new StubTask(22L)),
            new StubFormatAnalysis());
    LegacyProcessFactoryBridge bridge =
        new LegacyProcessFactoryBridge(new RecordingOptimizingFactory(true, planner, null));
    ActionDescriptor descriptor =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    TableActionPlan plan =
        bridge.plan(ActionPlanContext.builder(runtime, descriptor).table(table).build());
    assertTrue(plan.isReady());
    assertEquals(
        TableVersionStamp.UNKNOWN_ORDER, plan.getPinnedVersion().getRetentionOrderMillis());
  }

  @Test
  public void testKnownCleanupMappingsCannotBypassPins() {
    StubTable table = new StubTable(TableFormat.PAIMON, "100", 2000L);
    StubTableRuntime runtime =
        new StubTableRuntime(
            ServerTableIdentifier.of(21L, "cat", "db", "protected_tbl", TableFormat.PAIMON), table);
    for (Action action :
        Arrays.asList(
            IcebergActions.EXPIRE_SNAPSHOTS,
            IcebergActions.CLEAN_ORPHAN,
            IcebergActions.CLEAN_DANGLING_DELETE,
            PaimonActions.CLEAN_ORPHANS,
            IcebergActions.EXPIRE_DATA)) {
      RecordingMaintenanceFactory factory =
          new RecordingMaintenanceFactory(runtime, action, Action.register("punchlist-extra"));
      LegacyProcessFactoryBridge bridge =
          new LegacyProcessFactoryBridge(
              factory, Collections.singletonMap(action, TableActionClass.SYNC_METADATA));
      TableActionClass protectedClass =
          new LegacyProcessFactoryBridge(factory).mapActionToClass(action);
      assertEquals(protectedClass, bridge.mapActionToClass(action));
      assertTrue(
          bridge
              .evaluate(
                  ActionEvalContext.builder(runtime, protectedClass)
                      .legacyAction(action)
                      .activePins(
                          Collections.singletonList(
                              VersionPin.of(50L, TableActionClass.REWRITE_DATA, 100L, 2000L, 1L)))
                      .build())
              .isRetryable());
      assertEquals(0, factory.triggerCalls.get());
    }
  }

  @Test
  public void testTableFormatSerialVersionUidAndNoPreRegisteredLance() throws Exception {
    // Regression guard: TableFormat must preserve HEAD's implicit serialVersionUID and not eagerly
    // register "LANCE" before a Lance adapter module is installed.
    assertEquals(
        347323377192046471L, ObjectStreamClass.lookup(TableFormat.class).getSerialVersionUID());
    try (java.net.URLClassLoader fresh =
        new java.net.URLClassLoader(
            new java.net.URL[] {
              TableFormat.class.getProtectionDomain().getCodeSource().getLocation()
            },
            TableFormat.class.getClassLoader()) {
          @Override
          protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.equals(TableFormat.class.getName())) {
              return super.loadClass(name, resolve);
            }
            Class<?> type = findLoadedClass(name);
            return type == null ? findClass(name) : type;
          }
        }) {
      Class<?> tableFormat = fresh.loadClass(TableFormat.class.getName());
      assertNull(
          tableFormat
              .getMethod("valueOf", String.class)
              .invoke(null, FormatLifecyclePlugin.LANCE_FORMAT_NAME));
    }

    ByteArrayOutputStream bytesOut = new ByteArrayOutputStream();
    try (ObjectOutputStream oos = new ObjectOutputStream(bytesOut)) {
      oos.writeObject(TableFormat.ICEBERG);
    }
    try (ObjectInputStream ois =
        new ObjectInputStream(new ByteArrayInputStream(bytesOut.toByteArray()))) {
      assertEquals(TableFormat.ICEBERG, ois.readObject());
    }

    // Keep global TableFormat registry untouched when verifying LANCE policy matching.
    Constructor<TableFormat> ctor = TableFormat.class.getDeclaredConstructor(String.class);
    ctor.setAccessible(true);
    TableFormat simulatedLance = ctor.newInstance(FormatLifecyclePlugin.LANCE_FORMAT_NAME);
    LegacyProcessFactoryBridge bridge =
        new LegacyProcessFactoryBridge(new RecordingOptimizingFactory(true, null, null));
    ActionConflictPolicy lancePolicy = bridge.conflictPolicy(simulatedLance);
    ActionDescriptor rewrite =
        ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "compact", ActionUrgency.REWRITE)
            .build();
    ActionDescriptor index =
        ActionDescriptor.builder(TableActionClass.BUILD_INDEX, "ivf_pq", ActionUrgency.INDEX)
            .build();
    assertTrue(lancePolicy.conflictsWith(rewrite, index));
    assertFalse(bridge.conflictPolicy(TableFormat.ICEBERG).conflictsWith(rewrite, index));
  }

  @Test
  public void testOptimizingSingleLifecycleCloseAndDriftProtection() {
    StubTable table = new StubTable(TableFormat.PAIMON, "42", 1000L);
    StubTableRuntime runtime =
        new StubTableRuntime(
            ServerTableIdentifier.of(10L, "cat", "db", "tbl", TableFormat.PAIMON), table);
    runtime.setMaxExecuteRetryCount(4);

    StubTask task = new StubTask(10L);
    StubCommitter committer = new StubCommitter();
    StubFormatAnalysis reusableAnalysis = new StubFormatAnalysis();
    StubPlanner planner =
        new StubPlanner(
            true, OptimizingType.MAJOR, 42L, Collections.singletonList(task), reusableAnalysis);
    RecordingOptimizingFactory factory = new RecordingOptimizingFactory(true, planner, committer);

    LegacyProcessFactoryBridge bridge = new LegacyProcessFactoryBridge(factory);
    bridge.open(Collections.singletonMap("k", "v"));
    assertEquals("legacy-opt", bridge.name());
    assertFalse(bridge.supportsManagedCommitRecovery(TableFormat.PAIMON));
    assertEquals(Collections.singleton(TableFormat.PAIMON), bridge.supportedFormats());
    assertEquals(
        Collections.singleton(TableActionClass.REWRITE_DATA),
        bridge.supportedActionClasses(TableFormat.PAIMON));
    assertEquals(
        CommitPublicationProbe.ProbeOutcome.INDETERMINATE,
        bridge.publicationProbe(TableFormat.PAIMON).probe(table, CommitReceipt.unbound()));

    // 1. Ineligible runtime short-circuits without calling loadTable() or createPlanner()
    factory.eligible = false;
    TableVersionStamp snap42 = TableVersionStamp.singleDomain(42L, 987L);
    TableActionEvaluation ineligible =
        bridge.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                .observedVersion(snap42)
                .build());
    assertFalse(ineligible.isNecessary());
    assertEquals(0, runtime.loadTableCalls.get());
    assertEquals(0, factory.createPlannerCalls.get());

    // 2. Unchanged lastReconciledVersion short-circuits evaluate() unless forceEvaluate is true
    factory.eligible = true;
    TableActionEvaluation steady =
        bridge.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                .observedVersion(snap42)
                .lastReconciledVersion(snap42)
                .build());
    assertFalse(steady.isNecessary());
    assertEquals(0, factory.createPlannerCalls.get());

    // 3. Lightweight evaluate() never constructs a planner; plan() runs a single AutoCloseable
    // planner lifecycle
    TableActionEvaluation necessary =
        bridge.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                .table(table)
                .evaluateTimeMillis(1234L)
                .build());
    assertTrue(necessary.isNecessary());
    assertEquals(0, factory.createPlannerCalls.get());
    assertEquals(42L, necessary.getPinVersion().versionOf(TableVersionStamp.DEFAULT_DOMAIN).get());

    TableActionPlan plan =
        bridge.plan(
            ActionPlanContext.builder(runtime, necessary.getDescriptor())
                .table(table)
                .processId(99L)
                .expectedPinnedVersion(snap42)
                .availableCores(4.0D)
                .maxInputSizePerThread(1024L)
                .reusableAnalysis(reusableAnalysis)
                .build());
    assertEquals(1, factory.createPlannerCalls.get());
    assertEquals(1, planner.planCalls.get());
    assertEquals(1, planner.closeCalls.get());
    assertTrue(plan.isReady());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, plan.getMode());
    assertEquals(99L, plan.getPlannedProcessId());
    assertEquals(planner.getOptimizingType(), plan.getOptimizingType());
    assertEquals(987L, plan.getPinnedVersion().getRetentionOrderMillis());
    assertTrue(plan.isRequiresCentralCommit());
    assertEquals(1, plan.getTasks().size());
    assertSame(task, plan.getTasks().get(0));
    assertEquals(4, plan.getMaxTaskRetries());
    assertSame(reusableAnalysis, factory.lastSuppliedAnalysis.orElse(null));

    // 4. Version drift between expectedPinnedVersion and planner target returns REPLAN_REQUIRED
    TableActionPlan drifted =
        bridge.plan(
            ActionPlanContext.builder(runtime, necessary.getDescriptor())
                .table(table)
                .processId(99L)
                .expectedPinnedVersion(TableVersionStamp.singleDomain(41L, 900L))
                .build());
    assertTrue(drifted.isReplanRequired());
    assertFalse(drifted.isReady());
    assertEquals(
        TableVersionStamp.UNKNOWN_ORDER, drifted.getPinnedVersion().getRetentionOrderMillis());
    assertEquals(2, planner.planCalls.get());
    assertEquals(2, planner.closeCalls.get());

    // 4b. Non-empty expectedPinnedVersion vs empty/unverifiable planVersion fails closed as
    // REPLAN_REQUIRED
    planner.targetSnapshotId = -1L;
    planner.targetChangeSnapshotId = -1L;
    TableActionPlan emptyVersionPlan =
        bridge.plan(
            ActionPlanContext.builder(runtime, necessary.getDescriptor())
                .table(table)
                .processId(99L)
                .expectedPinnedVersion(snap42)
                .build());
    assertTrue(emptyVersionPlan.isReplanRequired());
    assertEquals(3, planner.planCalls.get());
    assertEquals(3, planner.closeCalls.get());
    planner.targetSnapshotId = 42L;

    // 5. planner.isNecessary() == false returns PlanStatus.EMPTY without invoking plan(), closes
    // planner
    planner.necessary = false;
    TableActionPlan emptyPlan =
        bridge.plan(
            ActionPlanContext.builder(runtime, necessary.getDescriptor()).table(table).build());
    assertTrue(emptyPlan.isEmpty());
    assertEquals(3, planner.planCalls.get());
    assertEquals(4, planner.closeCalls.get());

    // 5b. Null OptimizingPlanResult throws IllegalStateException and still closes planner
    planner.necessary = true;
    planner.returnNullPlan = true;
    assertThrows(
        IllegalStateException.class,
        () ->
            bridge.plan(
                ActionPlanContext.builder(runtime, necessary.getDescriptor())
                    .table(table)
                    .build()));
    assertEquals(4, planner.planCalls.get());
    assertEquals(5, planner.closeCalls.get());
    planner.returnNullPlan = false;

    // 6. Exception during planner.plan() closes AutoCloseable planner and attaches close failure
    planner.necessary = true;
    planner.throwOnPlan = new RuntimeException("plan failed");
    planner.throwOnClose = new IllegalStateException("close failed");
    RuntimeException thrown =
        assertThrows(
            RuntimeException.class,
            () ->
                bridge.plan(
                    ActionPlanContext.builder(runtime, necessary.getDescriptor())
                        .table(table)
                        .build()));
    assertEquals("plan failed", thrown.getMessage());
    assertEquals(6, planner.closeCalls.get());
    assertEquals(1, thrown.getSuppressed().length);
    assertEquals("close failed", thrown.getSuppressed()[0].getMessage());
    planner.throwOnPlan = null;
    planner.throwOnClose = null;

    // 7. Null planner or null committer fail loudly instead of returning silent empty
    factory.returnNullPlanner = true;
    assertThrows(
        IllegalStateException.class,
        () ->
            bridge.plan(
                ActionPlanContext.builder(runtime, necessary.getDescriptor())
                    .table(table)
                    .build()));
    factory.returnNullPlanner = false;

    factory.returnNullCommitter = true;
    assertThrows(
        IllegalStateException.class,
        () ->
            bridge.createCommitter(
                ActionCommitContext.builder(table, necessary.getDescriptor())
                    .processId(99L)
                    .targetVersionId(42L)
                    .successTasks(plan.getTasks())
                    .build()));
    factory.returnNullCommitter = false;

    Optional<TableOptimizingCommitter> bridgedCommitter =
        bridge.createCommitter(
            ActionCommitContext.builder(table, necessary.getDescriptor())
                .processId(99L)
                .targetVersionId(42L)
                .successTasks(plan.getTasks())
                .fromSequence(plan.getFromSequence())
                .toSequence(plan.getToSequence())
                .build());
    assertTrue(bridgedCommitter.isPresent());
    assertSame(committer, bridgedCommitter.get());
    bridge.close();
    assertTrue(factory.closed);
  }

  @Test
  public void testMaintenanceSingleTriggerPinProtectionAndExternalRecovery() {
    StubTable table = new StubTable(TableFormat.PAIMON, "100", 2000L);
    StubTableRuntime runtime =
        new StubTableRuntime(
            ServerTableIdentifier.of(20L, "cat", "db", "maint_tbl", TableFormat.PAIMON), table);
    runtime.setMaxExecuteRetryCount(2);

    Action customIndexAction = Action.register("custom-vector-index");
    Action customOverrideAction = Action.register("custom-special");
    RecordingMaintenanceFactory factory =
        new RecordingMaintenanceFactory(runtime, customIndexAction, customOverrideAction);

    LegacyProcessFactoryBridge bridge =
        new LegacyProcessFactoryBridge(
            factory, Collections.singletonMap(customOverrideAction, TableActionClass.BUILD_INDEX));

    ExecuteEngine engine = new StubExecuteEngine();
    bridge.availableExecuteEngines(Collections.singletonList(engine));
    assertEquals(1, factory.receivedEngines.size());
    assertEquals(Collections.singleton(TableFormat.PAIMON), bridge.supportedFormats());
    assertEquals(
        new HashSet<>(
            Arrays.asList(
                TableActionClass.SYNC_METADATA,
                TableActionClass.EXPIRE_VERSIONS,
                TableActionClass.RECLAIM_STORAGE,
                TableActionClass.BUILD_INDEX)),
        bridge.supportedActionClasses(TableFormat.PAIMON));

    // evaluate() must NEVER call delegate.trigger()!
    TableActionEvaluation syncEval =
        bridge.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.SYNC_METADATA)
                .legacyAction(PaimonActions.SYNC_TABLE_META)
                .table(table)
                .evaluateTimeMillis(500L)
                .build());
    assertTrue(syncEval.isNecessary());
    assertEquals(0, factory.triggerCalls.get());
    assertEquals(PaimonActions.SYNC_TABLE_META.getName(), syncEval.getDescriptor().getActionName());

    // plan() calls delegate.trigger() exactly ONCE and wraps ExternalAsyncJobSpec
    TableActionPlan syncPlan =
        bridge.plan(
            ActionPlanContext.builder(runtime, syncEval.getDescriptor()).processId(88L).build());
    assertEquals(1, factory.triggerCalls.get());
    assertTrue(syncPlan.isReady());
    assertEquals(ExecutionMode.EXTERNAL_ASYNC_ENGINE, syncPlan.getMode());
    assertEquals(88L, syncPlan.getPlannedProcessId());
    ExternalAsyncJobSpec jobSpec = syncPlan.getExternalJobSpec();
    assertNotNull(jobSpec);
    assertEquals(PaimonActions.SYNC_TABLE_META.getName(), jobSpec.getActionName());
    assertEquals("local", jobSpec.getExecutionEngine());
    assertEquals(2, jobSpec.getMaxRetries());
    assertSame(factory.lastCreatedProcess, jobSpec.getPreparedProcess());

    // Pin protection: EXPIRE_VERSIONS / RECLAIM_STORAGE defer via retryAfter when activePins exist
    VersionPin activePin = VersionPin.of(50L, TableActionClass.REWRITE_DATA, 100L, 2000L, 1L);
    TableActionEvaluation deferredExpire =
        bridge.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
                .activePins(Collections.singletonList(activePin))
                .build());
    assertFalse(deferredExpire.isNecessary());
    assertTrue(deferredExpire.isRetryable());
    assertTrue(deferredExpire.getNextCheckDelayMillis() > 0L);

    ActionDescriptor expireDesc =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                PaimonActions.EXPIRE_SNAPSHOTS.getName(),
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    TableActionPlan blockedExpirePlan =
        bridge.plan(
            ActionPlanContext.builder(runtime, expireDesc)
                .activePins(Collections.singletonList(activePin))
                .build());
    assertTrue(blockedExpirePlan.isEmpty());
    assertEquals(1, factory.triggerCalls.get()); // trigger NOT called!

    // Mismatched descriptor class attempting to disguise EXPIRE-SNAPSHOTS as SYNC_METADATA must
    // fail closed before calling trigger()
    ActionDescriptor spoofedExpireDesc =
        ActionDescriptor.builder(
                TableActionClass.SYNC_METADATA,
                PaimonActions.EXPIRE_SNAPSHOTS.getName(),
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    assertThrows(
        IllegalArgumentException.class,
        () ->
            bridge.plan(
                ActionPlanContext.builder(runtime, spoofedExpireDesc)
                    .activePins(Collections.singletonList(activePin))
                    .build()));
    assertEquals(1, factory.triggerCalls.get()); // trigger NOT called!

    // When delegate.trigger() returns empty, plan() returns PlanStatus.EMPTY without throwing
    factory.triggerEnabled = false;
    TableActionPlan emptyPlan =
        bridge.plan(ActionPlanContext.builder(runtime, syncEval.getDescriptor()).build());
    assertTrue(emptyPlan.isEmpty());
    assertEquals(2, factory.triggerCalls.get());

    // recoverExternalAction delegates directly to ProcessFactory.recover for shard takeover
    TableProcessStore store = new StubProcessStore(PaimonActions.SYNC_TABLE_META);
    Optional<TableProcess> recovered = bridge.recoverExternalAction(runtime, store);
    assertTrue(recovered.isPresent());
    assertSame(factory.lastRecoveredProcess, recovered.get());

    // Sibling action discovery & starvation prevention under EXPIRE_VERSIONS:
    // Both AUTO-CREATE-TAGS and EXPIRE-SNAPSHOTS are discovered and individually runnable.
    factory.triggerEnabled = true;
    List<String> expireActionNames =
        bridge.supportedActionNames(TableFormat.PAIMON, TableActionClass.EXPIRE_VERSIONS);
    assertEquals(
        Arrays.asList(
            IcebergActions.AUTO_CREATE_TAGS.getName(), PaimonActions.EXPIRE_SNAPSHOTS.getName()),
        expireActionNames);

    int triggersBeforeEval = factory.triggerCalls.get();
    List<TableActionEvaluation> evalAll =
        bridge.evaluateAll(
            ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS).build());
    assertEquals(triggersBeforeEval, factory.triggerCalls.get()); // evaluateAll never triggers
    assertEquals(2, evalAll.size());
    assertEquals(
        IcebergActions.AUTO_CREATE_TAGS.getName(), evalAll.get(0).getDescriptor().getActionName());
    assertEquals(
        PaimonActions.EXPIRE_SNAPSHOTS.getName(), evalAll.get(1).getDescriptor().getActionName());

    // Even when AUTO-CREATE-TAGS plans EMPTY, EXPIRE-SNAPSHOTS can be evaluated and triggered
    factory.emptyTriggerAction = IcebergActions.AUTO_CREATE_TAGS;
    TableActionEvaluation expireTagsEval =
        bridge.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
                .actionName(IcebergActions.AUTO_CREATE_TAGS.getName())
                .build());
    assertTrue(
        bridge
            .plan(ActionPlanContext.builder(runtime, expireTagsEval.getDescriptor()).build())
            .isEmpty());
    TableActionEvaluation expireSnapshotsEval =
        bridge.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
                .actionName(PaimonActions.EXPIRE_SNAPSHOTS.getName())
                .build());
    TableActionPlan expireSnapshotsPlan =
        bridge.plan(
            ActionPlanContext.builder(runtime, expireSnapshotsEval.getDescriptor())
                .processId(202L)
                .build());
    assertTrue(expireSnapshotsPlan.isReady());
    assertEquals(
        PaimonActions.EXPIRE_SNAPSHOTS.getName(),
        expireSnapshotsPlan.getExternalJobSpec().getActionName());
    assertEquals(triggersBeforeEval + 2, factory.triggerCalls.get());

    // Conflicting actionName + legacyAction is rejected eagerly
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
                .legacyAction(PaimonActions.EXPIRE_SNAPSHOTS)
                .actionName(IcebergActions.AUTO_CREATE_TAGS.getName())
                .build());
  }

  @Test
  public void testMixedDualDomainCoordinateExtractionAndDriftDetection() {
    TableSnapshot mixedSnapshot = new LegacyMixedSnapshot(100L, 120L, "change120_base100", 5000L);
    StubTable mixedTable = new StubTable(TableFormat.MIXED_ICEBERG, mixedSnapshot);
    StubTableRuntime runtime =
        new StubTableRuntime(
            ServerTableIdentifier.of(30L, "cat", "db", "mixed_tbl", TableFormat.MIXED_ICEBERG),
            mixedTable);

    StubTask task = new StubTask(30L);
    StubCommitter committer = new StubCommitter();
    StubPlanner planner =
        new StubPlanner(true, OptimizingType.MAJOR, 100L, Collections.singletonList(task), null);
    planner.targetChangeSnapshotId = 120L;
    RecordingOptimizingFactory factory =
        new RecordingOptimizingFactory(true, planner, committer, TableFormat.MIXED_ICEBERG);
    LegacyProcessFactoryBridge bridge = new LegacyProcessFactoryBridge(factory);

    // 1. Evaluate extracts explicit {base=100, change=120} from Mixed-style snapshot
    TableActionEvaluation eval =
        bridge.evaluate(
            ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA)
                .table(mixedTable)
                .build());
    assertTrue(eval.isNecessary());
    assertEquals(
        100L, eval.getPinVersion().versionOf(TableVersionStamp.BASE_DOMAIN).get().longValue());
    assertEquals(
        120L, eval.getPinVersion().versionOf(TableVersionStamp.CHANGE_DOMAIN).get().longValue());

    // 2. Exact dual-domain match {base=100, change=120} -> READY
    TableActionPlan readyPlan =
        bridge.plan(
            ActionPlanContext.builder(runtime, eval.getDescriptor())
                .table(mixedTable)
                .processId(301L)
                .expectedPinnedVersion(eval.getPinVersion())
                .build());
    assertTrue(readyPlan.isReady());

    // 3. Change snapshot drift 120 -> 121 -> REPLAN_REQUIRED
    planner.targetChangeSnapshotId = 121L;
    TableActionPlan changeDrifted =
        bridge.plan(
            ActionPlanContext.builder(runtime, eval.getDescriptor())
                .table(mixedTable)
                .processId(302L)
                .expectedPinnedVersion(eval.getPinVersion())
                .build());
    assertTrue(changeDrifted.isReplanRequired());

    // 4. Dual-domain expectedPin vs single-domain plan (missing change) -> REPLAN_REQUIRED
    planner.targetChangeSnapshotId = -1L;
    TableActionPlan missingChangePlan =
        bridge.plan(
            ActionPlanContext.builder(runtime, eval.getDescriptor())
                .table(mixedTable)
                .processId(303L)
                .expectedPinnedVersion(eval.getPinVersion())
                .build());
    assertTrue(missingChangePlan.isReplanRequired());

    // 5. FingerprintOnly expectedPin vs dualDomain plan without matching fingerprint ->
    // REPLAN_REQUIRED
    planner.targetChangeSnapshotId = 120L;
    TableActionPlan incomparablePlan =
        bridge.plan(
            ActionPlanContext.builder(runtime, eval.getDescriptor())
                .table(mixedTable)
                .processId(304L)
                .expectedPinnedVersion(TableVersionStamp.fingerprintOnly(5000L, "120_100"))
                .build());
    assertTrue(incomparablePlan.isReplanRequired());

    // 6. Single-domain {default=100} expectedPin vs base-only {base=100} -> READY
    planner.targetChangeSnapshotId = -1L;
    TableActionPlan normalizedBaseMatch =
        bridge.plan(
            ActionPlanContext.builder(runtime, eval.getDescriptor())
                .table(mixedTable)
                .processId(305L)
                .expectedPinnedVersion(TableVersionStamp.dualDomain(100L, -1L, 5000L))
                .build());
    assertTrue(normalizedBaseMatch.isReady());
  }

  private static final class RecordingOptimizingFactory implements ProcessFactory {
    private boolean eligible;
    private final StubPlanner planner;
    private final TableOptimizingCommitter committer;
    private final TableFormat supportedFormat;
    private final AtomicInteger createPlannerCalls = new AtomicInteger();
    private Optional<FormatTableAnalysis> lastSuppliedAnalysis = Optional.empty();
    private boolean returnNullPlanner;
    private boolean returnNullCommitter;
    private boolean closed;

    private RecordingOptimizingFactory(
        boolean eligible, StubPlanner planner, TableOptimizingCommitter committer) {
      this(eligible, planner, committer, TableFormat.PAIMON);
    }

    private RecordingOptimizingFactory(
        boolean eligible,
        StubPlanner planner,
        TableOptimizingCommitter committer,
        TableFormat supportedFormat) {
      this.eligible = eligible;
      this.planner = planner;
      this.committer = committer;
      this.supportedFormat = supportedFormat;
    }

    @Override
    public String name() {
      return "legacy-opt";
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {
      closed = true;
    }

    @Override
    public Set<TableFormat> supportedFormats() {
      return Collections.singleton(supportedFormat);
    }

    @Override
    public boolean isOptimizingEligible(TableRuntime tableRuntime) {
      return eligible;
    }

    @Override
    public TableOptimizingPlanner createPlanner(
        TableRuntime tableRuntime,
        AmoroTable<?> table,
        double availableCore,
        long maxInputSizePerThread,
        Optional<FormatTableAnalysis> tableAnalysis) {
      createPlannerCalls.incrementAndGet();
      this.lastSuppliedAnalysis = tableAnalysis;
      return returnNullPlanner ? null : planner;
    }

    @Override
    public TableOptimizingCommitter createCommitter(
        AmoroTable<?> table,
        long targetSnapshotId,
        long targetChangeSnapshotId,
        Collection<? extends StagedTaskDescriptor<?, ?, ?>> successTasks,
        Map<String, Long> fromSequence,
        Map<String, Long> toSequence) {
      return returnNullCommitter ? null : committer;
    }

    @Override
    public Map<TableFormat, Set<Action>> supportedActions() {
      return Collections.emptyMap();
    }

    @Override
    public Optional<TableProcess> trigger(TableRuntime tableRuntime, Action action) {
      return Optional.empty();
    }

    @Override
    public TableProcess recover(TableRuntime tableRuntime, TableProcessStore store)
        throws RecoverProcessFailedException {
      return null;
    }
  }

  private static final class RecordingMaintenanceFactory implements ProcessFactory {
    private final TableRuntime runtime;
    private final Set<Action> actions;
    private final Set<ExecuteEngine> receivedEngines = new HashSet<>();
    private final AtomicInteger triggerCalls = new AtomicInteger();
    private boolean triggerEnabled = true;
    private Action emptyTriggerAction;
    private TableProcess lastCreatedProcess;
    private TableProcess lastRecoveredProcess;

    private RecordingMaintenanceFactory(TableRuntime runtime, Action... extraActions) {
      this.runtime = runtime;
      this.actions =
          new HashSet<>(
              Arrays.asList(
                  PaimonActions.SYNC_TABLE_META,
                  PaimonActions.EXPIRE_SNAPSHOTS,
                  PaimonActions.CLEAN_ORPHANS,
                  IcebergActions.AUTO_CREATE_TAGS));
      this.actions.addAll(Arrays.asList(extraActions));
    }

    @Override
    public String name() {
      return "legacy-maint";
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {}

    @Override
    public void availableExecuteEngines(Collection<ExecuteEngine> allAvailableEngines) {
      receivedEngines.addAll(allAvailableEngines);
    }

    @Override
    public Map<TableFormat, Set<Action>> supportedActions() {
      return Collections.singletonMap(TableFormat.PAIMON, actions);
    }

    @Override
    public Optional<TableProcess> trigger(TableRuntime tableRuntime, Action action) {
      triggerCalls.incrementAndGet();
      if (!triggerEnabled || !actions.contains(action) || action.equals(emptyTriggerAction)) {
        return Optional.empty();
      }
      lastCreatedProcess = newProcess(action);
      return Optional.of(lastCreatedProcess);
    }

    @Override
    public TableProcess recover(TableRuntime tableRuntime, TableProcessStore store)
        throws RecoverProcessFailedException {
      lastRecoveredProcess = newProcess(store.getAction());
      return lastRecoveredProcess;
    }

    private TableProcess newProcess(Action action) {
      return new TableProcess(runtime, new StubExecuteEngine()) {
        @Override
        public Action getAction() {
          return action;
        }

        @Override
        public Map<String, String> getProcessParameters() {
          return Collections.singletonMap("k", "v");
        }

        @Override
        public Map<String, String> getSummary() {
          return Collections.emptyMap();
        }
      };
    }
  }

  private static final class StubPlanner implements TableOptimizingPlanner, AutoCloseable {
    private boolean necessary;
    private final OptimizingType type;
    private long targetSnapshotId;
    private long targetChangeSnapshotId = -1L;
    private final java.util.List<StubTask> tasks;
    private final FormatTableAnalysis analysis;
    private final AtomicInteger planCalls = new AtomicInteger();
    private final AtomicInteger closeCalls = new AtomicInteger();
    private boolean returnNullPlan;
    private RuntimeException throwOnPlan;
    private Exception throwOnClose;

    private StubPlanner(
        boolean necessary,
        OptimizingType type,
        long targetSnapshotId,
        java.util.List<StubTask> tasks,
        FormatTableAnalysis analysis) {
      this.necessary = necessary;
      this.type = type;
      this.targetSnapshotId = targetSnapshotId;
      this.tasks = tasks;
      this.analysis = analysis;
    }

    @Override
    public Optional<FormatTableAnalysis> tableAnalysis() {
      return Optional.ofNullable(analysis);
    }

    @Override
    public boolean isNecessary() {
      return necessary;
    }

    @Override
    public OptimizingPlanResult<?> plan() {
      planCalls.incrementAndGet();
      if (throwOnPlan != null) {
        throw throwOnPlan;
      }
      if (returnNullPlan) {
        return null;
      }
      return new OptimizingPlanResult<>(
          99L,
          type,
          1000L,
          targetSnapshotId,
          targetChangeSnapshotId,
          tasks,
          Collections.singletonMap("", 1L),
          Collections.singletonMap("", 2L));
    }

    @Override
    public OptimizingType getOptimizingType() {
      return type;
    }

    @Override
    public long getProcessId() {
      return 99L;
    }

    @Override
    public long getPlanTime() {
      return 1000L;
    }

    @Override
    public long getTargetSnapshotId() {
      return targetSnapshotId;
    }

    @Override
    public long getTargetChangeSnapshotId() {
      return targetChangeSnapshotId;
    }

    @Override
    public Map<String, Long> getFromSequence() {
      return Collections.singletonMap("", 1L);
    }

    @Override
    public Map<String, Long> getToSequence() {
      return Collections.singletonMap("", 2L);
    }

    @Override
    public void close() throws Exception {
      closeCalls.incrementAndGet();
      if (throwOnClose != null) {
        throw throwOnClose;
      }
    }
  }

  private static final class StubCommitter implements TableOptimizingCommitter {
    @Override
    public void commit() {}
  }

  private static final class StubTask extends StagedTaskDescriptor<String, String, String> {
    private StubTask(long tableId) {
      super(tableId, "in", new HashMap<>());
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

  private static final class StubFormatAnalysis implements FormatTableAnalysis {
    @Override
    public TableAnalysisKey key() {
      return null;
    }

    @Override
    public FormatPendingInput pendingInput() {
      return null;
    }

    @Override
    public TableHealthDetails healthDetails() {
      return null;
    }
  }

  private static final class StubTableRuntime implements TableRuntime {
    private final ServerTableIdentifier identifier;
    private final AmoroTable<?> table;
    private final AtomicInteger loadTableCalls = new AtomicInteger();
    private final TableConfiguration tableConfiguration = new TableConfiguration();

    private StubTableRuntime(ServerTableIdentifier identifier, AmoroTable<?> table) {
      this.identifier = identifier;
      this.table = table;
      this.tableConfiguration.setOptimizingConfig(new OptimizingConfig());
    }

    private void setMaxExecuteRetryCount(int count) {
      tableConfiguration.getOptimizingConfig().setMaxExecuteRetryCount(count);
    }

    @Override
    public java.util.List<? extends TableProcessStore> getProcessStates() {
      return Collections.emptyList();
    }

    @Override
    public java.util.List<? extends TableProcessStore> getProcessStates(Action action) {
      return Collections.emptyList();
    }

    @Override
    public String getGroupName() {
      return "default";
    }

    @Override
    public ServerTableIdentifier getTableIdentifier() {
      return identifier;
    }

    @Override
    public AmoroTable<?> loadTable() {
      loadTableCalls.incrementAndGet();
      return table;
    }

    @Override
    public TableConfiguration getTableConfiguration() {
      return tableConfiguration;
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
  }

  private static final class StubTable implements AmoroTable<Object> {
    private final TableFormat format;
    private final TableSnapshot snapshot;

    private StubTable(TableFormat format, String snapshotId, long commitTime) {
      this(
          format,
          new TableSnapshot() {
            @Override
            public long watermark() {
              return 0L;
            }

            @Override
            public long commitTime() {
              return commitTime;
            }

            @Override
            public String id() {
              return snapshotId;
            }

            @Override
            public String operation() {
              return "append";
            }

            @Override
            public long schemaId() {
              return 0L;
            }
          });
    }

    private StubTable(TableFormat format, TableSnapshot snapshot) {
      this.format = format;
      this.snapshot = snapshot;
    }

    @Override
    public TableIdentifier id() {
      return TableIdentifier.of("cat", "db", "tbl");
    }

    @Override
    public TableFormat format() {
      return format;
    }

    @Override
    public Map<String, String> properties() {
      return Collections.emptyMap();
    }

    @Override
    public Object originalTable() {
      return new Object();
    }

    @Override
    public TableSnapshot currentSnapshot() {
      return snapshot;
    }
  }

  private static final class LegacyMixedSnapshot implements TableSnapshot {
    private final long baseSnapshotId;
    private final long changeSnapshotId;
    private final String id;
    private final long commitTime;

    private LegacyMixedSnapshot(
        long baseSnapshotId, long changeSnapshotId, String id, long commitTime) {
      this.baseSnapshotId = baseSnapshotId;
      this.changeSnapshotId = changeSnapshotId;
      this.id = id;
      this.commitTime = commitTime;
    }

    @SuppressWarnings("unused")
    public long getBaseSnapshotId() {
      return baseSnapshotId;
    }

    @SuppressWarnings("unused")
    public long getChangeSnapshotId() {
      return changeSnapshotId;
    }

    @Override
    public long watermark() {
      return -1L;
    }

    @Override
    public long commitTime() {
      return commitTime;
    }

    @Override
    public String id() {
      return id;
    }

    @Override
    public String operation() {
      return "append";
    }

    @Override
    public long schemaId() {
      return 1L;
    }
  }

  private static final class StubProcessStore implements TableProcessStore {
    private final Action action;

    private StubProcessStore(Action action) {
      this.action = action;
    }

    @Override
    public long getProcessId() {
      return 1L;
    }

    @Override
    public long getTableId() {
      return 20L;
    }

    @Override
    public String getExternalProcessIdentifier() {
      return "ext-1";
    }

    @Override
    public ProcessStatus getStatus() {
      return ProcessStatus.RUNNING;
    }

    @Override
    public String getProcessType() {
      return action.getName();
    }

    @Override
    public String getProcessStage() {
      return "default";
    }

    @Override
    public String getExecutionEngine() {
      return "local";
    }

    @Override
    public int getRetryNumber() {
      return 0;
    }

    @Override
    public long getCreateTime() {
      return 0L;
    }

    @Override
    public long getFinishTime() {
      return 0L;
    }

    @Override
    public String getFailMessage() {
      return null;
    }

    @Override
    public Map<String, String> getProcessParameters() {
      return Collections.emptyMap();
    }

    @Override
    public Map<String, String> getSummary() {
      return Collections.emptyMap();
    }

    @Override
    public Action getAction() {
      return action;
    }

    @Override
    public void dispose() {}

    @Override
    public boolean tryTransitState(
        ProcessStatus newStatus,
        org.apache.amoro.process.ProcessEvent processEvent,
        String externalProcessIdentifier,
        String reason,
        Map<String, String> processParameters,
        Map<String, String> summary) {
      return true;
    }

    @Override
    public TableProcessOperation begin() {
      return null;
    }
  }

  private static final class StubExecuteEngine implements ExecuteEngine {
    @Override
    public EngineType engineType() {
      return EngineType.of("local");
    }

    @Override
    public ProcessStatus getStatus(String processIdentifier) {
      return ProcessStatus.RUNNING;
    }

    @Override
    public String submitTableProcess(TableProcess tableProcess) {
      return "id";
    }

    @Override
    public ProcessStatus tryCancelTableProcess(
        TableProcess tableProcess, String processIdentifier) {
      return ProcessStatus.CANCELED;
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {}

    @Override
    public String name() {
      return "local";
    }
  }
}
