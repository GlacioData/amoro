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

package org.apache.amoro.formats.paimon.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalActionExecutionContext;
import org.apache.amoro.controlplane.spi.LocalActionTask;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.formats.paimon.PaimonCatalogFactory;
import org.apache.amoro.formats.paimon.PaimonRuntimeSupport;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.PaimonTableCreationTime;
import org.apache.amoro.formats.paimon.optimizing.PaimonOptimizingEligibility;
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.process.HttpRemoteSparkStandAloneSubmit;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.utils.JacksonUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.concurrent.CancellationException;

/**
 * Behavioral equivalence tests for {@link PaimonFormatLifecyclePlugin} across configuration
 * validation, {@code REWRITE_DATA}, {@code sync-table-meta}, {@code expire-snapshots}, and {@code
 * clean-orphans}.
 */
@DisplayName("Paimon Unified Lifecycle Equivalence")
public class TestPaimonUnifiedLifecycleEquivalence {

  private static final long START_DELAY_MILLIS = 10_000L;
  private static final long PIN_RETRY_MILLIS = 30_000L;

  @Test
  @DisplayName(
      "Validates full unified YAML properties without side effects and owns no duplicate state keys")
  void validPropertiesAndStateOwnership() {
    boolean discovered = false;
    for (FormatLifecyclePlugin plugin : ServiceLoader.load(FormatLifecyclePlugin.class)) {
      if (plugin instanceof PaimonFormatLifecyclePlugin) {
        discovered = true;
      }
    }
    assertTrue(discovered, "ServiceLoader must discover PaimonFormatLifecyclePlugin");

    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    Map<String, String> standardYaml = fullUnifiedProperties();
    plugin.validateProperties(standardYaml);
    plugin.open(standardYaml);

    assertEquals("paimon", plugin.name());
    assertEquals(Collections.singleton(TableFormat.PAIMON), plugin.supportedFormats());
    assertTrue(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.ICEBERG));
    assertEquals(
        EnumSet.of(
            TableActionClass.REWRITE_DATA,
            TableActionClass.SYNC_METADATA,
            TableActionClass.EXPIRE_VERSIONS,
            TableActionClass.RECLAIM_STORAGE),
        plugin.supportedActionClasses(TableFormat.PAIMON));

    // PaimonTableCreationTime.KEY is owned by PaimonRuntimeSupport; plugin must not duplicate it.
    PaimonRuntimeSupport runtimeSupport = new PaimonRuntimeSupport();
    assertTrue(runtimeSupport.requiredStates().contains(PaimonTableCreationTime.KEY));
    assertTrue(plugin.requiredStates(TableFormat.PAIMON).isEmpty());
    assertFalse(plugin.requiredStates(TableFormat.PAIMON).contains(PaimonTableCreationTime.KEY));
    assertTrue(plugin.requiredStates(TableFormat.ICEBERG).isEmpty());

    // Stateless validateProperties must never mutate already-opened plugin configuration.
    plugin.validateProperties(Collections.singletonMap("optimizing.enabled", "false"));
    assertTrue(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    assertEquals(
        Optional.of(Duration.ZERO), plugin.initialDelay(TableFormat.PAIMON, "sync-table-meta"));

    plugin.close();
  }

  @ParameterizedTest(name = "Invalid property {0}={1} fails fast before open")
  @CsvSource({
    "unknown.key, true",
    "optimizing.enabled, yes",
    "sync-table-meta.enabled, 1",
    "expire-snapshots.enabled, invalid",
    "clean-orphans.enabled, enabled",
    "sync-table-meta.initial-delay, -1s",
    "sync-table-meta.initial-delay, not-a-duration",
    "sync-table-meta.initial-delay, 9223372036854775807ms",
    "sync-table-meta.interval, 0s",
    "sync-table-meta.interval, -5m",
    "sync-table-meta.trigger-parallelism, 0",
    "sync-table-meta.trigger-parallelism, -2",
    "sync-table-meta.trigger-parallelism, 1.5",
    "sync-table-meta.trigger-parallelism, 2147483648",
    "expire-snapshots.interval, 0h",
    "expire-snapshots.interval, 42xx",
    "clean-orphans.interval, 0s",
    "clean-orphans.interval, -1h",
    "clean-orphans.static-table-threshold, 0d",
    "clean-orphans.static-table-threshold, -3d",
    "spark-version, 3.5.4",
    "spark-version, abc",
    "spark-version, 0"
  })
  void invalidPropertiesFailFastWithoutMutatingOpenPlugin(String key, String value) {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(fullUnifiedProperties());

    Map<String, String> invalid = Collections.singletonMap(key, value);
    assertThrows(IllegalArgumentException.class, () -> plugin.validateProperties(invalid));
    assertThrows(IllegalArgumentException.class, () -> plugin.open(invalid));
    // Blank values must also fail fast.
    for (String blankKey :
        new String[] {
          "optimizing.enabled", "expire-snapshots.engine", "clean-orphans.engine", "spark-version"
        }) {
      Map<String, String> blank = Collections.singletonMap(blankKey, "  ");
      assertThrows(IllegalArgumentException.class, () -> plugin.validateProperties(blank));
    }

    assertTrue(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    plugin.close();
  }

  @Test
  @DisplayName(
      "optimizing.enabled=false disables REWRITE_DATA while keeping 3 maintenance actions enabled")
  void optimizingDisabledLeavesThreeMaintenanceActionsEnabled() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    Map<String, String> props = fullUnifiedProperties();
    props.put("optimizing.enabled", "false");
    plugin.open(props);

    assertFalse(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    assertEquals(
        EnumSet.of(
            TableActionClass.SYNC_METADATA,
            TableActionClass.EXPIRE_VERSIONS,
            TableActionClass.RECLAIM_STORAGE),
        plugin.supportedActionClasses(TableFormat.PAIMON));

    TableRuntime runtime = maintenanceRuntime(eligibleProperties(), new TableCleanupState());
    assertFalse(
        plugin.isActionEnabled(
            runtime,
            descriptor(TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)));
    assertTrue(
        plugin.isActionEnabled(
            runtime,
            descriptor(
                TableActionClass.SYNC_METADATA,
                "sync-table-meta",
                ActionUrgency.NORMAL_MAINTENANCE)));
    assertTrue(
        plugin.isActionEnabled(
            runtime,
            descriptor(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)));
    assertTrue(
        plugin.isActionEnabled(
            runtime,
            descriptor(TableActionClass.RECLAIM_STORAGE, "clean-orphans", ActionUrgency.LOW_GC)));

    assertFalse(
        plugin
            .evaluate(ActionEvalContext.builder(runtime, TableActionClass.REWRITE_DATA).build())
            .isNecessary());

    PaimonTable mockTable = mock(PaimonTable.class);
    TableSnapshot snapshot = mock(TableSnapshot.class);
    long now = System.currentTimeMillis() + 60_000L;
    when(snapshot.commitTime()).thenReturn(now - 1_000L);
    when(mockTable.currentSnapshot()).thenReturn(snapshot);
    when(mockTable.snapshotCount()).thenReturn(15L);
    doReturn(mockTable).when(runtime).loadTable();

    assertTrue(
        plugin.evaluate(evalContext(runtime, TableActionClass.SYNC_METADATA, now)).isNecessary());
    assertTrue(
        plugin.evaluate(evalContext(runtime, TableActionClass.EXPIRE_VERSIONS, now)).isNecessary());
    assertTrue(
        plugin.evaluate(evalContext(runtime, TableActionClass.RECLAIM_STORAGE, now)).isNecessary());
    plugin.close();
  }

  @Test
  @DisplayName("sync-table-meta initialDelay distinguishes unset/empty vs 0s vs positive duration")
  void syncTableMetaInitialDelaySemantics() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    TableRuntime runtime = maintenanceRuntime(Collections.emptyMap(), new TableCleanupState());

    // Case 1: unset -> Optional.empty(), first run waits START_DELAY + interval.
    long before = System.currentTimeMillis();
    plugin.open(Collections.emptyMap());
    assertEquals(Optional.empty(), plugin.initialDelay(TableFormat.PAIMON, "sync-table-meta"));
    TableActionEvaluation waiting =
        plugin.evaluate(evalContext(runtime, TableActionClass.SYNC_METADATA, before));
    assertFalse(waiting.isNecessary());
    long expectedMinDelay = Duration.ofHours(48).toMillis() + START_DELAY_MILLIS;
    assertTrue(waiting.getNextCheckDelayMillis() >= expectedMinDelay - 1_000L);
    long due = before + waiting.getNextCheckDelayMillis();
    assertTrue(
        plugin.evaluate(evalContext(runtime, TableActionClass.SYNC_METADATA, due)).isNecessary());

    // Case 2: explicit "0s" -> Optional.of(Duration.ZERO), first run due after START_DELAY + 0s.
    before = System.currentTimeMillis();
    plugin.open(Collections.singletonMap("sync-table-meta.initial-delay", "0s"));
    long after = System.currentTimeMillis();
    assertEquals(
        Optional.of(Duration.ZERO), plugin.initialDelay(TableFormat.PAIMON, "sync-table-meta"));
    assertFalse(
        plugin
            .evaluate(evalContext(runtime, TableActionClass.SYNC_METADATA, before + 9_999L))
            .isNecessary());
    assertTrue(
        plugin
            .evaluate(
                evalContext(runtime, TableActionClass.SYNC_METADATA, after + START_DELAY_MILLIS))
            .isNecessary());

    // Case 3: explicit "15s" -> Optional.of(Duration.ofSeconds(15)), first run due after 25s.
    before = System.currentTimeMillis();
    plugin.open(Collections.singletonMap("sync-table-meta.initial-delay", "15s"));
    after = System.currentTimeMillis();
    assertEquals(
        Optional.of(Duration.ofSeconds(15)),
        plugin.initialDelay(TableFormat.PAIMON, "sync-table-meta"));
    assertFalse(
        plugin
            .evaluate(evalContext(runtime, TableActionClass.SYNC_METADATA, before + 24_999L))
            .isNecessary());
    assertTrue(
        plugin
            .evaluate(evalContext(runtime, TableActionClass.SYNC_METADATA, after + 25_000L))
            .isNecessary());

    // Disabled / wrong action / non-PAIMON always return Optional.empty().
    assertEquals(Optional.empty(), plugin.initialDelay(TableFormat.PAIMON, "expire-snapshots"));
    assertEquals(Optional.empty(), plugin.initialDelay(TableFormat.ICEBERG, "sync-table-meta"));
    plugin.open(Collections.singletonMap("sync-table-meta.enabled", "false"));
    assertEquals(Optional.empty(), plugin.initialDelay(TableFormat.PAIMON, "sync-table-meta"));
    plugin.close();
  }

  @ParameterizedTest(
      name = "sync-table-meta carries trigger-parallelism={0} on ExecutionRequirement")
  @CsvSource({"1", "2", "7"})
  void syncTableMetaTriggerParallelismAndIneligibleTable(int parallelism) {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    Map<String, String> props = new HashMap<>();
    props.put("sync-table-meta.initial-delay", "0s");
    props.put("sync-table-meta.trigger-parallelism", Integer.toString(parallelism));
    plugin.open(props);

    // Explicitly ineligible for optimizing (write-only=false, self-optimizing.enabled=false).
    Map<String, String> tableProps = new HashMap<>();
    tableProps.put(CoreOptions.WRITE_ONLY.key(), "false");
    tableProps.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "false");
    TableRuntime runtime = maintenanceRuntime(tableProps, new TableCleanupState());

    long due = System.currentTimeMillis() + START_DELAY_MILLIS + 1_000L;
    TableActionEvaluation eval =
        plugin.evaluate(evalContext(runtime, TableActionClass.SYNC_METADATA, due));
    assertTrue(eval.isNecessary());
    assertEquals(
        ExecutionRequirement.localMaintenance(parallelism, PinExclusionCapability.NONE),
        eval.getExecutionRequirement());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, eval.getExecutionRequirement().getMode());
    assertEquals(parallelism, eval.getExecutionRequirement().getConcurrencyLimit());

    // Drift in admitted concurrency limit triggers REPLAN_REQUIRED.
    TableActionPlan replan =
        plugin.plan(
            planContext(runtime, eval, due)
                .toBuilder()
                .admittedRequirement(
                    ExecutionRequirement.localMaintenance(
                        parallelism + 1, PinExclusionCapability.NONE))
                .build());
    assertTrue(replan.isReplanRequired());

    TableActionPlan plan = plugin.plan(planContext(runtime, eval, due));
    assertTrue(plan.isReady());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, plan.getMode());
    assertNotNull(plan.getLocalMaintenanceSpec().getCustomTask());

    verify(runtime, never()).loadTable();
    plugin.close();
  }

  @Test
  @DisplayName(
      "sync-table-meta LocalActionTask executes fenced creation time update, propagates epoch conflicts, and syncs metadata")
  void syncTableMetaLocalTaskFencingAndMetadataSync(@TempDir Path warehouse) throws Exception {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(Collections.singletonMap("sync-table-meta.initial-delay", "0s"));
    TableRuntime runtime = maintenanceRuntime(Collections.emptyMap(), new TableCleanupState());
    long due = System.currentTimeMillis() + START_DELAY_MILLIS + 1_000L;
    TableActionEvaluation eval =
        plugin.evaluate(evalContext(runtime, TableActionClass.SYNC_METADATA, due));
    TableActionPlan plan = plugin.plan(planContext(runtime, eval, due));
    assertEquals(CleanupTimestampField.NONE, plan.getLocalMaintenanceSpec().getTimestampField());
    LocalActionTask task = plan.getLocalMaintenanceSpec().getCustomTask();

    PaimonTable pkTable = createPrimaryKeyTable(warehouse, "sync_equiv_pk");
    commitBatchAppend(pkTable.originalTable(), 1, "alpha");

    LocalActionExecutionContext context = mock(LocalActionExecutionContext.class);
    ServerTableIdentifier trustedId =
        ServerTableIdentifier.of(42L, "cat", "db1", "sync_equiv_pk", TableFormat.PAIMON);
    when(context.getTableIdentifier()).thenReturn(trustedId);
    doReturn(pkTable).when(context).loadTable();

    RuntimeStateConflictException directConflict =
        new RuntimeStateConflictException(42L, "paimon_table_creation_time");
    RuntimeException wrappedConflict =
        new IllegalStateException("wrapped epoch conflict", directConflict);
    CancellationException canceled = new CancellationException("shard fenced");
    doThrow(directConflict)
        .doThrow(wrappedConflict)
        .doThrow(canceled)
        .doThrow(new IllegalStateException("non-fenced schema error"))
        .doNothing()
        .when(context)
        .updateFormatStateFenced(eq(PaimonTableCreationTime.KEY), any());

    assertSame(
        directConflict,
        assertThrows(RuntimeStateConflictException.class, () -> task.execute(context)));
    assertSame(
        directConflict,
        assertThrows(RuntimeStateConflictException.class, () -> task.execute(context)));
    assertSame(canceled, assertThrows(CancellationException.class, () -> task.execute(context)));
    verify(context, never()).syncExternalTableMetadata(any());

    // Non-fenced schema creation-time error logs warning and proceeds to metadata sync.
    assertTrue(task.execute(context).isEmpty());
    ArgumentCaptor<ExternalTableMetadataSnapshot> snapshotCaptor =
        ArgumentCaptor.forClass(ExternalTableMetadataSnapshot.class);
    verify(context).syncExternalTableMetadata(snapshotCaptor.capture());
    ExternalTableMetadataSnapshot synced = snapshotCaptor.getValue();
    assertSame(trustedId, synced.getTableIdentifier());
    assertEquals("id", synced.getPrimaryKey());
    assertEquals("1", synced.getSnapshotId());
    assertEquals(Integer.valueOf(1), synced.getNumBuckets());
    assertTrue(synced.getSchemaJson().contains("name"));
    assertNotNull(synced.getTableLocation());
    assertNotNull(synced.getBaseLocation());

    clearInvocations(context);
    InOrder order = inOrder(context);
    assertTrue(task.execute(context).isEmpty());
    order.verify(context).updateFormatStateFenced(eq(PaimonTableCreationTime.KEY), any());
    order.verify(context).syncExternalTableMetadata(any());
    plugin.close();
  }

  @ParameterizedTest(
      name = "expire-snapshots eligibility write-only={0}, self-optimizing.enabled={1} -> {2}")
  @CsvSource({
    "false, false, false",
    "true, false, false",
    "false, true, false",
    "true, true, true"
  })
  void expireSnapshotsRespectsOptimizingEligibility(
      boolean writeOnly, boolean selfOptimizing, boolean expectedEligible) {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(fullUnifiedProperties());

    Map<String, String> tableProps = new HashMap<>();
    tableProps.put(CoreOptions.WRITE_ONLY.key(), Boolean.toString(writeOnly));
    tableProps.put(
        PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, Boolean.toString(selfOptimizing));
    long now = Duration.ofDays(10).toMillis();
    TableCleanupState cleanup =
        new TableCleanupState().setLastSnapshotsExpiringTime(now - Duration.ofHours(48).toMillis());
    TableRuntime runtime = maintenanceRuntime(tableProps, cleanup);
    PaimonTable table = mock(PaimonTable.class);
    when(table.snapshotCount()).thenReturn(20L);
    doReturn(table).when(runtime).loadTable();

    assertEquals(expectedEligible, plugin.isOptimizingEligible(runtime));
    TableActionEvaluation eval =
        plugin.evaluate(evalContext(runtime, TableActionClass.EXPIRE_VERSIONS, now));
    assertEquals(expectedEligible, eval.isNecessary());
    if (!expectedEligible) {
      verify(runtime, never()).getState(TableCleanupState.KEY);
      verify(runtime, never()).loadTable();
    }
    plugin.close();
  }

  @ParameterizedTest(
      name = "expire-snapshots time-retained={0}, pluginInterval={1} -> scheduleInterval={2}s")
  @CsvSource({
    "30m, 4h, 14400",
    "1h, 4h, 14400",
    "2h, 4h, 7200",
    "48h, 24h, 172800",
    "not-a-duration, 4h, 14400"
  })
  void expireSnapshotsHonorsTimeRetainedOverrideAboveOneHour(
      String timeRetained, String pluginInterval, long expectedSeconds) {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(Collections.singletonMap("expire-snapshots.interval", pluginInterval));

    Map<String, String> props = eligibleProperties();
    props.put(CoreOptions.SNAPSHOT_TIME_RETAINED.key(), timeRetained);
    long now = Duration.ofDays(20).toMillis();
    long expectedMillis = Duration.ofSeconds(expectedSeconds).toMillis();
    TableCleanupState cleanup =
        new TableCleanupState().setLastSnapshotsExpiringTime(now - expectedMillis);
    TableRuntime runtime = maintenanceRuntime(props, cleanup);
    PaimonTable table = mock(PaimonTable.class);
    when(table.snapshotCount()).thenReturn(20L);
    doReturn(table).when(runtime).loadTable();

    assertEquals(
        Optional.of(Duration.ofSeconds(expectedSeconds)),
        plugin.scheduleInterval(TableFormat.PAIMON, runtime, "expire-snapshots"));
    TableActionEvaluation notDue =
        plugin.evaluate(evalContext(runtime, TableActionClass.EXPIRE_VERSIONS, now - 1L));
    assertFalse(notDue.isNecessary());
    assertEquals(1L, notDue.getNextCheckDelayMillis());
    verify(runtime, never()).loadTable();

    TableActionEvaluation due =
        plugin.evaluate(evalContext(runtime, TableActionClass.EXPIRE_VERSIONS, now));
    assertTrue(due.isNecessary());
    plugin.close();
  }

  @ParameterizedTest(
      name = "expire-snapshots num-retained.max={0}, snapshotCount={1} -> necessary={2}")
  @CsvSource({
    "unset, 10, false",
    "unset, 11, true",
    "5, 10, false",
    "5, 11, true",
    "15, 15, false",
    "15, 16, true"
  })
  void expireSnapshotsHonorsSnapshotCountGreaterThanMaxOfTenAndNumRetainedMax(
      String numRetainedMax, long snapshotCount, boolean expectedNecessary) {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(fullUnifiedProperties());

    Map<String, String> props = eligibleProperties();
    if (!"unset".equals(numRetainedMax)) {
      props.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), numRetainedMax);
    }
    long now = Duration.ofDays(10).toMillis();
    TableCleanupState cleanup =
        new TableCleanupState().setLastSnapshotsExpiringTime(now - Duration.ofHours(25).toMillis());
    TableRuntime runtime = maintenanceRuntime(props, cleanup);
    PaimonTable table = mock(PaimonTable.class);
    when(table.snapshotCount()).thenReturn(snapshotCount);
    doReturn(table).when(runtime).loadTable();

    TableActionEvaluation eval =
        plugin.evaluate(evalContext(runtime, TableActionClass.EXPIRE_VERSIONS, now));
    assertEquals(expectedNecessary, eval.isNecessary());
    plugin.close();
  }

  @Test
  @DisplayName(
      "expire-snapshots plans sl-spark-http ExternalAsyncJobSpec with escaped identifiers and frozen hql/older_than")
  void expireSnapshotsPlansFrozenEscapedSparkJob() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(fullUnifiedProperties());
    HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
    engine.open(Collections.singletonMap("execute.user", "lakehouse-bot"));
    plugin.availableExecuteEngines(Collections.singletonList(engine));

    Map<String, String> props = eligibleProperties();
    props.put(CoreOptions.SNAPSHOT_TIME_RETAINED.key(), "2h");
    props.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), "12");
    long now = Duration.ofDays(10).toMillis();
    TableCleanupState cleanup =
        new TableCleanupState().setLastSnapshotsExpiringTime(now - Duration.ofHours(3).toMillis());
    TableRuntime runtime = maintenanceRuntime(props, cleanup);
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(23L, "cat", "d'b", "ord\\ers", TableFormat.PAIMON));
    PaimonTable table = mock(PaimonTable.class);
    when(table.snapshotCount()).thenReturn(15L);
    doReturn(table).when(runtime).loadTable();

    // Active pin defers via retryAfter without calling loadTable().
    VersionPin pin = VersionPin.of(1L, TableActionClass.REWRITE_DATA, 1L, 1000L, 1000L);
    TableActionEvaluation pinned =
        plugin.evaluate(
            evalContext(runtime, TableActionClass.EXPIRE_VERSIONS, now)
                .toBuilder()
                .activePins(Collections.singletonList(pin))
                .build());
    assertFalse(pinned.isNecessary());
    assertTrue(pinned.isRetryable());
    assertEquals(PIN_RETRY_MILLIS, pinned.getNextCheckDelayMillis());
    verify(runtime, never()).loadTable();

    TableActionEvaluation eval =
        plugin.evaluate(evalContext(runtime, TableActionClass.EXPIRE_VERSIONS, now));
    assertTrue(eval.isNecessary());
    assertEquals(
        ExecutionRequirement.externalAsyncEngine("sl-spark-http", PinExclusionCapability.NONE),
        eval.getExecutionRequirement());

    long triggerTime = now + 500L;
    TableActionPlan plan = plugin.plan(planContext(runtime, eval, triggerTime));
    assertTrue(plan.isReady());
    assertEquals(ExecutionMode.EXTERNAL_ASYNC_ENGINE, plan.getMode());
    ExternalAsyncJobSpec spec = plan.getExternalJobSpec();
    assertNotNull(spec);
    assertEquals("sl-spark-http", spec.getExecutionEngine());
    assertEquals(
        CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME, spec.getCleanupTimestampField());
    assertNull(spec.getCleanupTimestampOverrideMillis());

    String expectedOlderThan =
        new Timestamp(triggerTime - Duration.ofHours(2).toMillis()).toString();
    Map<String, String> params = spec.getParameters();
    assertEquals(expectedOlderThan, params.get("older_than"));
    assertEquals("lakehouse-bot", params.get("curUser"));
    assertEquals("354", params.get("sparkVersion"));
    assertEquals(
        "CALL sys.expire_snapshots(table => 'd\\'b.ord\\\\ers', retain_max => 12, older_than => '"
            + expectedOlderThan
            + "', options => 'snapshot.expire.limit=500,snapshot.expire.execution-mode=async,"
            + "snapshot.ignore-empty-commit=true,snapshot.clean-empty-directories=true')",
        params.get("hql"));

    // Mutating table properties after planning does not alter the frozen ExternalAsyncJobSpec.
    props.put(CoreOptions.SNAPSHOT_TIME_RETAINED.key(), "12h");
    assertEquals(expectedOlderThan, params.get("older_than"));
    assertThrows(UnsupportedOperationException.class, () -> params.put("hql", "tampered"));
    assertEquals(
        spec, JacksonUtil.parseObject(JacksonUtil.toJSONString(spec), ExternalAsyncJobSpec.class));

    engine.close();
    plugin.close();
  }

  @Test
  @DisplayName(
      "clean-orphans checks static-table threshold ahead of lastCommitTime <= lastExecuteTime")
  void cleanOrphansStaticTableEvaluatedAheadOfLastCommitCheck() throws Exception {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(fullUnifiedProperties());

    long now = Duration.ofDays(15).toMillis();
    long lastClean = now - Duration.ofHours(48).toMillis();
    long staticCommitTime = lastClean - Duration.ofDays(5).toMillis();
    assertTrue(staticCommitTime <= lastClean);
    assertTrue(now - staticCommitTime >= Duration.ofDays(6).toMillis());

    TableCleanupState cleanup = new TableCleanupState().setLastOrphanFilesCleanTime(lastClean);
    TableRuntime runtime = maintenanceRuntime(eligibleProperties(), cleanup);
    TableSnapshot snapshot = mock(TableSnapshot.class);
    when(snapshot.commitTime()).thenReturn(staticCommitTime);
    PaimonTable table = mock(PaimonTable.class);
    when(table.currentSnapshot()).thenReturn(snapshot);
    doReturn(table).when(runtime).loadTable();

    TableActionEvaluation eval =
        plugin.evaluate(evalContext(runtime, TableActionClass.RECLAIM_STORAGE, now));
    assertTrue(eval.isNecessary());
    assertEquals(
        ExecutionRequirement.localMaintenance(0, PinExclusionCapability.NONE),
        eval.getExecutionRequirement());

    TableActionPlan plan = plugin.plan(planContext(runtime, eval, now + 200L));
    assertTrue(plan.isReady());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, plan.getMode());
    LocalMaintenanceSpec localSpec = plan.getLocalMaintenanceSpec();
    assertNotNull(localSpec);
    assertEquals(CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME, localSpec.getTimestampField());
    assertEquals(Long.valueOf(now), localSpec.getTimestampOverrideMillis());

    LocalActionExecutionContext localExec = mock(LocalActionExecutionContext.class);
    assertTrue(localSpec.getCustomTask().execute(localExec).isEmpty());
    verifyNoInteractions(localExec);

    // If table receives a fresh commit after eval but before plan, plan requests REPLAN_REQUIRED.
    when(snapshot.commitTime()).thenReturn(lastClean + 1_000L);
    assertTrue(plugin.plan(planContext(runtime, eval, now + 200L)).isReplanRequired());

    plugin.close();
  }

  @ParameterizedTest(
      name = "clean-orphans active table with lastCommitDelta={0}ms -> necessary={1}")
  @CsvSource({"-1000, false", "0, false", "1, true"})
  void cleanOrphansActiveTableCommitWatermarkBoundaries(
      long deltaMillis, boolean expectedNecessary) {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(fullUnifiedProperties());

    long now = Duration.ofDays(15).toMillis();
    long lastClean = now - Duration.ofHours(48).toMillis();
    long commitTime = lastClean + deltaMillis;
    // Ensure table is active (idle time strictly below 6d threshold).
    assertTrue(now - commitTime < Duration.ofDays(6).toMillis());

    TableCleanupState cleanup = new TableCleanupState().setLastOrphanFilesCleanTime(lastClean);
    TableRuntime runtime = maintenanceRuntime(eligibleProperties(), cleanup);
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(23L, "cat", "d\\b", "t'x", TableFormat.PAIMON));
    TableSnapshot snapshot = mock(TableSnapshot.class);
    when(snapshot.commitTime()).thenReturn(commitTime);
    PaimonTable table = mock(PaimonTable.class);
    when(table.currentSnapshot()).thenReturn(snapshot);
    doReturn(table).when(runtime).loadTable();

    TableActionEvaluation eval =
        plugin.evaluate(evalContext(runtime, TableActionClass.RECLAIM_STORAGE, now));
    assertEquals(expectedNecessary, eval.isNecessary());
    if (expectedNecessary) {
      assertEquals(
          ExecutionRequirement.externalAsyncEngine("sl-spark-http", PinExclusionCapability.NONE),
          eval.getExecutionRequirement());
      long triggerTime = now + 250L;
      TableActionPlan plan = plugin.plan(planContext(runtime, eval, triggerTime));
      assertTrue(plan.isReady());
      assertEquals(ExecutionMode.EXTERNAL_ASYNC_ENGINE, plan.getMode());
      ExternalAsyncJobSpec job = plan.getExternalJobSpec();
      assertNotNull(job);
      assertEquals("sl-spark-http", job.getExecutionEngine());
      assertEquals(
          CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME, job.getCleanupTimestampField());
      assertEquals(Long.valueOf(triggerTime), job.getCleanupTimestampOverrideMillis());
      assertEquals(
          Long.toString(triggerTime), job.getParameters().get("clean-orphans-trigger-time"));
      assertEquals(
          "CALL sys.remove_orphan_files(table => 'd\\\\b.t\\'x')", job.getParameters().get("hql"));
      assertEquals(
          job, JacksonUtil.parseObject(JacksonUtil.toJSONString(job), ExternalAsyncJobSpec.class));
    }
    plugin.close();
  }

  @Test
  @DisplayName(
      "clean-orphans throws IllegalStateException on unreadable/missing lastCommitTime so scheduler backs off without falsely treating as static or advancing watermark")
  void cleanOrphansUnreadableOrMissingLastCommitTimeBacksOffSafely() {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(fullUnifiedProperties());

    long now = Duration.ofDays(15).toMillis();
    long lastClean = now - Duration.ofHours(48).toMillis();
    TableCleanupState cleanup = new TableCleanupState().setLastOrphanFilesCleanTime(lastClean);
    TableRuntime runtime = maintenanceRuntime(eligibleProperties(), cleanup);
    PaimonTable table = mock(PaimonTable.class);
    doReturn(table).when(runtime).loadTable();

    IllegalStateException ioFailure = new IllegalStateException("metastore unreachable");
    when(table.currentSnapshot()).thenReturn(null).thenThrow(ioFailure);

    ActionEvalContext context = evalContext(runtime, TableActionClass.RECLAIM_STORAGE, now);
    // Missing snapshot throws IllegalStateException (never classified as static or skipped).
    assertThrows(IllegalStateException.class, () -> plugin.evaluate(context));
    // Unreadable snapshot propagates cause via IllegalStateException for scheduler retry backoff.
    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> plugin.evaluate(context));
    assertSame(ioFailure, thrown.getCause());
    assertEquals(lastClean, cleanup.getLastOrphanFilesCleanTime());
    verify(runtime, never()).updateState(eq(TableCleanupState.KEY), any());
    plugin.close();
  }

  @Test
  @DisplayName(
      "REWRITE_DATA evaluates, plans, extracts commit tokens, and creates committers for append and primary-key tables")
  void rewriteDataEndToEndAppendAndPrimaryKey(@TempDir Path warehouse) throws Exception {
    PaimonFormatLifecyclePlugin plugin = new PaimonFormatLifecyclePlugin();
    plugin.open(fullUnifiedProperties());

    PaimonTable appendTable = createAppendTable(warehouse, "equiv_append");
    commitBatchAppend(appendTable.originalTable(), 1, "one");
    commitBatchAppend(appendTable.originalTable(), 2, "two");

    TableConfiguration tableConfig = new TableConfiguration();
    OptimizingConfig optConfig = new OptimizingConfig();
    optConfig.setEnabled(true);
    optConfig.setMinorLeastInterval(0);
    optConfig.setFullTriggerInterval(-1);
    optConfig.setMaxExecuteRetryCount(2);
    optConfig.setMaxTaskSize(64L * 1024L * 1024L);
    tableConfig.setOptimizingConfig(optConfig);

    TableRuntime appendRuntime = mock(TableRuntime.class);
    when(appendRuntime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(appendRuntime.getTableIdentifier())
        .thenReturn(
            ServerTableIdentifier.of(101L, "cat", "db1", "equiv_append", TableFormat.PAIMON));
    when(appendRuntime.getTableConfig()).thenReturn(appendTable.properties());
    when(appendRuntime.getTableConfiguration()).thenReturn(tableConfig);
    when(appendRuntime.loadTable()).thenAnswer(inv -> appendTable);

    OptimizationContext optCtx = mock(OptimizationContext.class);
    when(optCtx.getOptimizingConfig()).thenReturn(optConfig);

    ActionEvalContext appendCtx =
        ActionEvalContext.builder(appendRuntime, TableActionClass.REWRITE_DATA)
            .table(appendTable)
            .optimizationContext(optCtx)
            .build();
    TableActionEvaluation appendEval = plugin.evaluate(appendCtx);
    assertTrue(appendEval.isNecessary());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, appendEval.getExecutionRequirement().getMode());
    assertFalse(appendEval.getPinVersion().isEmpty());

    // Already reconciled version skips unless forceEvaluate=true.
    assertFalse(
        plugin
            .evaluate(
                appendCtx
                    .toBuilder()
                    .lastReconciledVersion(appendEval.getObservedVersion())
                    .build())
            .isNecessary());
    assertTrue(
        plugin
            .evaluate(
                appendCtx
                    .toBuilder()
                    .lastReconciledVersion(appendEval.getObservedVersion())
                    .forceEvaluate(true)
                    .build())
            .isNecessary());

    TableActionPlan appendPlan =
        plugin.plan(
            ActionPlanContext.builder(appendRuntime, appendEval.getDescriptor())
                .table(appendTable)
                .processId(5001L)
                .admittedRequirement(appendEval.getExecutionRequirement())
                .reusableAnalysis(appendEval.getReusableAnalysis())
                .expectedPinnedVersion(appendEval.getPinVersion())
                .build());
    assertTrue(appendPlan.isReady());
    assertTrue(appendPlan.isRequiresCentralCommit());
    assertEquals(2, appendPlan.getMaxTaskRetries());
    assertFalse(appendPlan.getTasks().isEmpty());
    assertEquals(
        plugin.extractCommitToken(appendPlan), plugin.recoveryCommitToken(appendPlan.getTasks()));
    assertTrue(
        plugin
            .createCommitter(
                ActionCommitContext.builder(appendTable, appendEval.getDescriptor())
                    .processId(appendPlan.getPlannedProcessId())
                    .successTasks(appendPlan.getTasks())
                    .build())
            .isPresent());

    PaimonTable pkTable = createPrimaryKeyTable(warehouse, "equiv_pk");
    for (int i = 1; i <= 5; i++) {
      commitBatchAppend(pkTable.originalTable(), i, "v" + i);
    }
    TableRuntime pkRuntime = mock(TableRuntime.class);
    when(pkRuntime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(pkRuntime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(102L, "cat", "db1", "equiv_pk", TableFormat.PAIMON));
    when(pkRuntime.getTableConfig()).thenReturn(pkTable.properties());
    when(pkRuntime.getTableConfiguration()).thenReturn(tableConfig);
    when(pkRuntime.loadTable()).thenAnswer(inv -> pkTable);

    TableActionEvaluation pkEval =
        plugin.evaluate(
            ActionEvalContext.builder(pkRuntime, TableActionClass.REWRITE_DATA)
                .table(pkTable)
                .build());
    assertTrue(pkEval.isNecessary());
    TableActionPlan pkPlan =
        plugin.plan(
            ActionPlanContext.builder(pkRuntime, pkEval.getDescriptor())
                .table(pkTable)
                .processId(5002L)
                .expectedPinnedVersion(pkEval.getPinVersion())
                .build());
    assertTrue(pkPlan.isReady());
    assertEquals(plugin.extractCommitToken(pkPlan), plugin.recoveryCommitToken(pkPlan.getTasks()));
    assertTrue(
        plugin
            .createCommitter(
                ActionCommitContext.builder(pkTable, pkEval.getDescriptor())
                    .processId(pkPlan.getPlannedProcessId())
                    .successTasks(pkPlan.getTasks())
                    .build())
            .isPresent());

    // Disabling optimizing.enabled returns empty committer even for valid REWRITE_DATA context.
    plugin.open(Collections.singletonMap("optimizing.enabled", "false"));
    assertFalse(
        plugin
            .createCommitter(
                ActionCommitContext.builder(pkTable, pkEval.getDescriptor())
                    .processId(pkPlan.getPlannedProcessId())
                    .successTasks(pkPlan.getTasks())
                    .build())
            .isPresent());
    plugin.close();
  }

  private static Map<String, String> fullUnifiedProperties() {
    Map<String, String> properties = new HashMap<>();
    properties.put("optimizing.enabled", "true");
    properties.put("sync-table-meta.enabled", "true");
    properties.put("sync-table-meta.initial-delay", "0s");
    properties.put("sync-table-meta.interval", "48h");
    properties.put("sync-table-meta.trigger-parallelism", "2");
    properties.put("expire-snapshots.enabled", "true");
    properties.put("expire-snapshots.interval", "24h");
    properties.put("expire-snapshots.engine", "sl-spark-http");
    properties.put("clean-orphans.enabled", "true");
    properties.put("clean-orphans.interval", "48h");
    properties.put("clean-orphans.static-table-threshold", "6d");
    properties.put("clean-orphans.engine", "sl-spark-http");
    properties.put("spark-version", "354");
    return properties;
  }

  private static Map<String, String> eligibleProperties() {
    Map<String, String> properties = new HashMap<>();
    properties.put(CoreOptions.WRITE_ONLY.key(), "true");
    properties.put(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true");
    return properties;
  }

  private static TableRuntime maintenanceRuntime(
      Map<String, String> properties, TableCleanupState cleanup) {
    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(23L, "cat", "db", "orders", TableFormat.PAIMON));
    when(runtime.getTableConfig()).thenReturn(properties);
    when(runtime.getState(TableCleanupState.KEY)).thenReturn(cleanup);
    return runtime;
  }

  private static ActionDescriptor descriptor(
      TableActionClass actionClass, String name, ActionUrgency urgency) {
    return ActionDescriptor.builder(actionClass, name, urgency).build();
  }

  private static ActionEvalContext evalContext(
      TableRuntime runtime, TableActionClass actionClass, long evaluateTimeMillis) {
    return ActionEvalContext.builder(runtime, actionClass)
        .evaluateTimeMillis(evaluateTimeMillis)
        .build();
  }

  private static ActionPlanContext planContext(
      TableRuntime runtime, TableActionEvaluation evaluation, long planTimeMillis) {
    assertTrue(evaluation.isNecessary());
    return ActionPlanContext.builder(runtime, evaluation.getDescriptor())
        .admittedRequirement(evaluation.getExecutionRequirement())
        .processId(234L)
        .planTimeMillis(planTimeMillis)
        .build();
  }

  private static PaimonTable createAppendTable(Path warehouse, String tableName) throws Exception {
    Catalog catalog = openCatalog(warehouse);
    catalog.createDatabase("db1", true);
    Schema schema =
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .option("bucket", "-1")
            .option("target-file-size", "1 kb")
            .option(CoreOptions.COMPACTION_MIN_FILE_NUM.key(), "2")
            .option(CoreOptions.WRITE_ONLY.key(), "true")
            .option(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true")
            .build();
    Identifier id = Identifier.create("db1", tableName);
    catalog.createTable(id, schema, true);
    return new PaimonTable(
        TableIdentifier.of("test_paimon", "db1", tableName), catalog.getTable(id));
  }

  private static PaimonTable createPrimaryKeyTable(Path warehouse, String tableName)
      throws Exception {
    Catalog catalog = openCatalog(warehouse);
    catalog.createDatabase("db1", true);
    Schema schema =
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("name", DataTypes.STRING())
            .primaryKey("id")
            .option("bucket", "1")
            .option(CoreOptions.WRITE_ONLY.key(), "true")
            .option(PaimonOptimizingEligibility.SELF_OPTIMIZING_ENABLED, "true")
            .build();
    Identifier id = Identifier.create("db1", tableName);
    catalog.createTable(id, schema, true);
    return new PaimonTable(
        TableIdentifier.of("test_paimon", "db1", tableName), catalog.getTable(id));
  }

  private static Catalog openCatalog(Path warehouse) {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogOptions.WAREHOUSE.key(), warehouse.toUri().toString());
    return PaimonCatalogFactory.paimonCatalog(props, new Configuration());
  }

  private static void commitBatchAppend(Table table, int id, String name) throws Exception {
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    try (BatchTableWrite write = builder.newWrite();
        BatchTableCommit commit = builder.newCommit()) {
      write.write(GenericRow.of(id, BinaryString.fromString(name)));
      List<CommitMessage> messages = write.prepareCommit();
      commit.commit(messages);
    }
  }
}
