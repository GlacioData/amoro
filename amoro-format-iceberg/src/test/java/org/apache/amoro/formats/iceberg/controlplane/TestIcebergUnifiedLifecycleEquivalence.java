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

package org.apache.amoro.formats.iceberg.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.DataExpirationConfig;
import org.apache.amoro.config.OptimizingConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.config.TagConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.LocalActionExecutionContext;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.formats.iceberg.IcebergTable;
import org.apache.amoro.formats.iceberg.maintainer.IcebergTableMaintainer;
import org.apache.amoro.formats.iceberg.maintainer.MixedTableMaintainer;
import org.apache.amoro.formats.iceberg.optimizing.KeyedTableCommit;
import org.apache.amoro.formats.iceberg.optimizing.UnKeyedTableCommit;
import org.apache.amoro.formats.mixed.MixedTable;
import org.apache.amoro.maintainer.MaintainerMetrics;
import org.apache.amoro.maintainer.OptimizingInfo;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.mixed.CatalogLoader;
import org.apache.amoro.mixed.MixedFormatCatalog;
import org.apache.amoro.op.OverwriteBaseFiles;
import org.apache.amoro.optimizing.OptimizationContext;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.PrimaryKeySpec;
import org.apache.amoro.table.TableCleanupState;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.amoro.utils.TablePropertyUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

/**
 * Parameterized multi-lake behavioral equivalence suite for {@link IcebergFormatLifecyclePlugin}
 * and {@link VersionPinRetentionGuard} across {@link TableFormat#ICEBERG}, {@link
 * TableFormat#MIXED_ICEBERG}, and {@link TableFormat#MIXED_HIVE} ({@code S010-PR6} / {@code T045}).
 */
@DisplayName("Iceberg & Mixed Unified Lifecycle Equivalence")
public class TestIcebergUnifiedLifecycleEquivalence {

  private static final Schema TEST_SCHEMA =
      new Schema(
          Types.NestedField.required(1, "id", Types.LongType.get()),
          Types.NestedField.required(2, "name", Types.StringType.get()));

  private static final long BASE_EVAL_TIME_MS = 1_700_000_000_000L;

  static Stream<Arguments> formatActionEquivalenceMatrix() {
    return Stream.of(
        // expire-snapshots: all 3 formats
        Arguments.of(
            TableFormat.ICEBERG,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            true,
            PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
            StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
            CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
            Duration.ofHours(1)),
        Arguments.of(
            TableFormat.MIXED_ICEBERG,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            true,
            PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
            StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
            CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
            Duration.ofHours(1)),
        Arguments.of(
            TableFormat.MIXED_HIVE,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            true,
            PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
            StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
            CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
            Duration.ofHours(1)),
        // clean-orphan-files: all 3 formats
        Arguments.of(
            TableFormat.ICEBERG,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphan-files",
            true,
            PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
            StandardMaintenanceOp.CLEAN_ORPHAN_FILES,
            CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
            Duration.ofDays(1)),
        Arguments.of(
            TableFormat.MIXED_ICEBERG,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphan-files",
            true,
            PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
            StandardMaintenanceOp.CLEAN_ORPHAN_FILES,
            CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
            Duration.ofDays(1)),
        Arguments.of(
            TableFormat.MIXED_HIVE,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphan-files",
            true,
            PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER,
            StandardMaintenanceOp.CLEAN_ORPHAN_FILES,
            CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME,
            Duration.ofDays(1)),
        // clean-dangling-delete-files: ICEBERG only
        Arguments.of(
            TableFormat.ICEBERG,
            TableActionClass.RECLAIM_STORAGE,
            "clean-dangling-delete-files",
            true,
            PinExclusionCapability.NONE,
            StandardMaintenanceOp.CLEAN_DANGLING_DELETE_FILES,
            CleanupTimestampField.LAST_DANGLING_DELETE_FILES_CLEAN_TIME,
            Duration.ofDays(1)),
        Arguments.of(
            TableFormat.MIXED_ICEBERG,
            TableActionClass.RECLAIM_STORAGE,
            "clean-dangling-delete-files",
            false,
            PinExclusionCapability.NONE,
            StandardMaintenanceOp.CLEAN_DANGLING_DELETE_FILES,
            CleanupTimestampField.LAST_DANGLING_DELETE_FILES_CLEAN_TIME,
            Duration.ofDays(1)),
        Arguments.of(
            TableFormat.MIXED_HIVE,
            TableActionClass.RECLAIM_STORAGE,
            "clean-dangling-delete-files",
            false,
            PinExclusionCapability.NONE,
            StandardMaintenanceOp.CLEAN_DANGLING_DELETE_FILES,
            CleanupTimestampField.LAST_DANGLING_DELETE_FILES_CLEAN_TIME,
            Duration.ofDays(1)),
        // expire-data: all 3 formats
        Arguments.of(
            TableFormat.ICEBERG,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-data",
            true,
            PinExclusionCapability.NONE,
            StandardMaintenanceOp.EXPIRE_DATA,
            CleanupTimestampField.LAST_DATA_EXPIRING_TIME,
            Duration.ofDays(1)),
        Arguments.of(
            TableFormat.MIXED_ICEBERG,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-data",
            true,
            PinExclusionCapability.NONE,
            StandardMaintenanceOp.EXPIRE_DATA,
            CleanupTimestampField.LAST_DATA_EXPIRING_TIME,
            Duration.ofDays(1)),
        Arguments.of(
            TableFormat.MIXED_HIVE,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-data",
            true,
            PinExclusionCapability.NONE,
            StandardMaintenanceOp.EXPIRE_DATA,
            CleanupTimestampField.LAST_DATA_EXPIRING_TIME,
            Duration.ofDays(1)),
        // auto-create-tags: ICEBERG only
        Arguments.of(
            TableFormat.ICEBERG,
            TableActionClass.EXPIRE_VERSIONS,
            "auto-create-tags",
            true,
            PinExclusionCapability.NONE,
            StandardMaintenanceOp.AUTO_CREATE_TAGS,
            CleanupTimestampField.NONE,
            Duration.ofMinutes(1)),
        Arguments.of(
            TableFormat.MIXED_ICEBERG,
            TableActionClass.EXPIRE_VERSIONS,
            "auto-create-tags",
            false,
            PinExclusionCapability.NONE,
            StandardMaintenanceOp.AUTO_CREATE_TAGS,
            CleanupTimestampField.NONE,
            Duration.ofMinutes(1)),
        Arguments.of(
            TableFormat.MIXED_HIVE,
            TableActionClass.EXPIRE_VERSIONS,
            "auto-create-tags",
            false,
            PinExclusionCapability.NONE,
            StandardMaintenanceOp.AUTO_CREATE_TAGS,
            CleanupTimestampField.NONE,
            Duration.ofMinutes(1)),
        // sync-hive-tables: MIXED_HIVE only (with customTask, standardOp == null)
        Arguments.of(
            TableFormat.ICEBERG,
            TableActionClass.SYNC_METADATA,
            "sync-hive-tables",
            false,
            PinExclusionCapability.NONE,
            null,
            CleanupTimestampField.NONE,
            Duration.ofMinutes(10)),
        Arguments.of(
            TableFormat.MIXED_ICEBERG,
            TableActionClass.SYNC_METADATA,
            "sync-hive-tables",
            false,
            PinExclusionCapability.NONE,
            null,
            CleanupTimestampField.NONE,
            Duration.ofMinutes(10)),
        Arguments.of(
            TableFormat.MIXED_HIVE,
            TableActionClass.SYNC_METADATA,
            "sync-hive-tables",
            true,
            PinExclusionCapability.NONE,
            null,
            CleanupTimestampField.NONE,
            Duration.ofMinutes(10)));
  }

  @ParameterizedTest(name = "[{index}] {0} / {2} -> supported={3}")
  @MethodSource("formatActionEquivalenceMatrix")
  @DisplayName(
      "6-action format matrix enforces applicability, ExecutionMode, and LocalMaintenanceSpec")
  void testSixActionFormatEquivalenceMatrix(
      TableFormat format,
      TableActionClass actionClass,
      String actionName,
      boolean expectedSupported,
      PinExclusionCapability expectedPinCapability,
      @Nullable StandardMaintenanceOp expectedStandardOp,
      CleanupTimestampField expectedTimestampField,
      Duration expectedDefaultInterval) {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    plugin.open(
        Collections.singletonMap(
            IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "true"));

    TableRuntime runtime = mockRuntime(format, true, true, true, true, true, true);
    ActionDescriptor probeDesc =
        ActionDescriptor.builder(actionClass, actionName, ActionUrgency.NORMAL_MAINTENANCE)
            .requiredCapability(CapabilityTag.CPU_GENERAL)
            .build();

    assertEquals(
        expectedSupported,
        plugin.supportedActionNames(format, actionClass).contains(actionName),
        () -> "supportedActionNames mismatch for " + format + "/" + actionName);
    assertEquals(
        expectedSupported,
        plugin.isActionEnabled(runtime, probeDesc),
        () -> "isActionEnabled mismatch for " + format + "/" + actionName);
    assertEquals(
        expectedSupported ? Optional.of(expectedDefaultInterval) : Optional.empty(),
        plugin.scheduleInterval(format, runtime, actionName),
        () -> "scheduleInterval mismatch for " + format + "/" + actionName);
    assertEquals(Optional.empty(), plugin.initialDelay(format, actionName));

    TableActionEvaluation eval =
        plugin.evaluate(
            ActionEvalContext.builder(runtime, actionClass)
                .actionName(actionName)
                .evaluateTimeMillis(BASE_EVAL_TIME_MS)
                .build());
    assertEquals(expectedSupported, eval.isNecessary());

    if (expectedSupported) {
      assertEquals(actionName, eval.getDescriptor().getActionName());
      ExecutionRequirement expectedReq =
          ExecutionRequirement.localMaintenance(0, expectedPinCapability);
      assertEquals(expectedReq, eval.getExecutionRequirement());

      TableActionPlan plan =
          plugin.plan(
              ActionPlanContext.builder(runtime, eval.getDescriptor())
                  .processId(101L)
                  .admittedRequirement(expectedReq)
                  .build());
      assertTrue(plan.isReady());
      assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, plan.getMode());
      assertFalse(plan.isRequiresCentralCommit());
      LocalMaintenanceSpec spec = plan.getLocalMaintenanceSpec();
      assertNotNull(spec);
      assertEquals(expectedTimestampField, spec.getTimestampField());
      if (expectedStandardOp != null) {
        assertTrue(spec.isStandardOp());
        assertEquals(expectedStandardOp, spec.getStandardOp());
        assertNull(spec.getCustomTask());
      } else {
        assertFalse(spec.isStandardOp());
        assertNull(spec.getStandardOp());
        assertNotNull(spec.getCustomTask());
      }

      // Admitted requirement drift must always trigger REPLAN_REQUIRED
      ExecutionRequirement driftedReq =
          ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL);
      TableActionPlan drifted =
          plugin.plan(
              ActionPlanContext.builder(runtime, eval.getDescriptor())
                  .processId(102L)
                  .admittedRequirement(driftedReq)
                  .build());
      assertTrue(drifted.isReplanRequired());
    } else {
      TableActionPlan emptyPlan =
          plugin.plan(
              ActionPlanContext.builder(runtime, probeDesc)
                  .processId(103L)
                  .admittedRequirement(
                      ExecutionRequirement.localMaintenance(0, expectedPinCapability))
                  .build());
      assertFalse(emptyPlan.isReady());
      assertFalse(emptyPlan.isReplanRequired());
      assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, emptyPlan.getMode());
    }

    verify(runtime, never()).loadTable();
    plugin.close();
  }

  static Stream<Arguments> invalidPluginProperties() {
    return Stream.of(
        Arguments.of("unknown key", Collections.singletonMap("unknown.key", "true")),
        Arguments.of(
            "paimon key rejected", Collections.singletonMap("sync-table-meta.enabled", "true")),
        Arguments.of("blank key", Collections.singletonMap("   ", "true")),
        Arguments.of("null key", Collections.singletonMap((String) null, "true")),
        Arguments.of(
            "blank value",
            Collections.singletonMap(IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "  ")),
        Arguments.of(
            "null value",
            Collections.singletonMap(IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, null)),
        Arguments.of(
            "invalid boolean yes",
            Collections.singletonMap(IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "yes")),
        Arguments.of(
            "invalid boolean numeric",
            Collections.singletonMap(
                IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_ENABLED_KEY, "1")),
        Arguments.of(
            "zero duration",
            Collections.singletonMap(
                IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "0s")),
        Arguments.of(
            "negative duration",
            Collections.singletonMap(
                IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_INTERVAL_KEY, "-5min")),
        Arguments.of(
            "sub-millisecond duration",
            Collections.singletonMap(
                IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_INTERVAL_KEY, "500us")),
        Arguments.of(
            "invalid unit 30m",
            Collections.singletonMap(IcebergFormatLifecyclePlugin.EXPIRE_DATA_INTERVAL_KEY, "30m")),
        Arguments.of(
            "non-duration text",
            Collections.singletonMap(
                IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_INTERVAL_KEY, "not-a-duration")));
  }

  @ParameterizedTest(name = "[{index}] {0}")
  @MethodSource("invalidPluginProperties")
  @DisplayName(
      "validateProperties and open fail fast on invalid YAML properties without mutating live config")
  void testValidatePropertiesFailFastPreservesPriorConfig(
      String caseName, Map<String, String> invalidProps) {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    Map<String, String> baseline = new LinkedHashMap<>();
    baseline.put(IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "false");
    baseline.put(IcebergFormatLifecyclePlugin.ICEBERG_OPTIMIZING_ENABLED_KEY, "true");
    baseline.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "true");
    plugin.open(baseline);

    assertThrows(
        IllegalArgumentException.class, () -> plugin.validateProperties(invalidProps), caseName);
    assertThrows(IllegalArgumentException.class, () -> plugin.open(invalidProps), caseName);

    // Live configuration remains intact after failed validateProperties / open
    assertTrue(plugin.isOptimizingEnabled(TableFormat.ICEBERG));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.MIXED_ICEBERG));
    assertTrue(
        plugin
            .supportedActionClasses(TableFormat.MIXED_HIVE)
            .contains(TableActionClass.SYNC_METADATA));
    plugin.close();
  }

  static Stream<Arguments> optimizingOverrideMatrix() {
    return Stream.of(
        Arguments.of("true", null, null, null, TableFormat.ICEBERG, true),
        Arguments.of("false", "true", null, null, TableFormat.ICEBERG, true),
        Arguments.of("false", "true", null, null, TableFormat.MIXED_ICEBERG, false),
        Arguments.of("false", "true", null, null, TableFormat.MIXED_HIVE, false),
        Arguments.of("true", null, "false", null, TableFormat.MIXED_ICEBERG, false),
        Arguments.of("true", null, "false", null, TableFormat.MIXED_HIVE, true),
        Arguments.of("true", null, null, "false", TableFormat.MIXED_HIVE, false),
        Arguments.of("false", null, null, "true", TableFormat.MIXED_HIVE, true),
        Arguments.of("true", null, null, null, TableFormat.PAIMON, false));
  }

  @ParameterizedTest(
      name = "[{index}] global={0}, ice={1}, mixedIce={2}, mixedHive={3} on {4} -> {5}")
  @MethodSource("optimizingOverrideMatrix")
  @DisplayName(
      "Per-format optimizing.enabled overrides and raw table-property switches align with isActionEnabled")
  void testPerFormatOptimizingOverridesAndSwitches(
      String globalEnabled,
      @Nullable String icebergOverride,
      @Nullable String mixedIcebergOverride,
      @Nullable String mixedHiveOverride,
      TableFormat format,
      boolean expectedPluginEnabled) {
    Map<String, String> props = new LinkedHashMap<>();
    props.put(IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, globalEnabled);
    if (icebergOverride != null) {
      props.put(IcebergFormatLifecyclePlugin.ICEBERG_OPTIMIZING_ENABLED_KEY, icebergOverride);
    }
    if (mixedIcebergOverride != null) {
      props.put(
          IcebergFormatLifecyclePlugin.MIXED_ICEBERG_OPTIMIZING_ENABLED_KEY, mixedIcebergOverride);
    }
    if (mixedHiveOverride != null) {
      props.put(IcebergFormatLifecyclePlugin.MIXED_HIVE_OPTIMIZING_ENABLED_KEY, mixedHiveOverride);
    }

    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    plugin.open(props);

    assertEquals(expectedPluginEnabled, plugin.isOptimizingEnabled(format));

    TableRuntime tableEnabled = mockRuntime(format, true, false, false, false, false, false);
    TableRuntime tableDisabled = mockRuntime(format, false, false, false, false, false, false);
    ActionDescriptor rewriteDesc =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    ActionDescriptor legacyRewriteDesc =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA,
                IcebergActions.REWRITE.getName(),
                ActionUrgency.REWRITE)
            .build();

    assertEquals(expectedPluginEnabled, plugin.isOptimizingEligible(tableEnabled));
    assertEquals(expectedPluginEnabled, plugin.isActionEnabled(tableEnabled, rewriteDesc));
    assertEquals(expectedPluginEnabled, plugin.isActionEnabled(tableEnabled, legacyRewriteDesc));
    assertFalse(plugin.isOptimizingEligible(tableDisabled));
    assertFalse(plugin.isActionEnabled(tableDisabled, rewriteDesc));

    // Raw tableConfig fallback (when getTableConfiguration() returns null)
    TableRuntime rawFallbackRuntime = mock(TableRuntime.class);
    when(rawFallbackRuntime.getFormat()).thenReturn(format);
    when(rawFallbackRuntime.getTableConfiguration()).thenReturn(null);
    when(rawFallbackRuntime.getTableConfig())
        .thenReturn(Collections.singletonMap(TableProperties.ENABLE_SELF_OPTIMIZING, "false"));
    assertFalse(plugin.isOptimizingEligible(rawFallbackRuntime));

    when(rawFallbackRuntime.getTableConfig())
        .thenReturn(Collections.singletonMap(TableProperties.ENABLE_SELF_OPTIMIZING, "true"));
    assertEquals(expectedPluginEnabled, plugin.isOptimizingEligible(rawFallbackRuntime));

    verify(tableEnabled, never()).loadTable();
    verify(tableDisabled, never()).loadTable();
    verify(rawFallbackRuntime, never()).loadTable();
    plugin.close();
  }

  static Stream<Arguments> dueBoundaryMatrix() {
    return Stream.of(
        Arguments.of(
            TableFormat.ICEBERG,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY,
            "1h",
            Duration.ofHours(1),
            CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME),
        Arguments.of(
            TableFormat.MIXED_ICEBERG,
            TableActionClass.RECLAIM_STORAGE,
            "clean-orphan-files",
            IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_INTERVAL_KEY,
            "1d",
            Duration.ofDays(1),
            CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME),
        Arguments.of(
            TableFormat.ICEBERG,
            TableActionClass.RECLAIM_STORAGE,
            "clean-dangling-delete-files",
            IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_INTERVAL_KEY,
            "1d",
            Duration.ofDays(1),
            CleanupTimestampField.LAST_DANGLING_DELETE_FILES_CLEAN_TIME),
        Arguments.of(
            TableFormat.MIXED_HIVE,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-data",
            IcebergFormatLifecyclePlugin.EXPIRE_DATA_INTERVAL_KEY,
            "1d",
            Duration.ofDays(1),
            CleanupTimestampField.LAST_DATA_EXPIRING_TIME),
        Arguments.of(
            TableFormat.ICEBERG,
            TableActionClass.EXPIRE_VERSIONS,
            "expire-snapshots",
            IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY,
            "10min",
            Duration.ofMinutes(10),
            CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME));
  }

  @ParameterizedTest(name = "[{index}] {0} / {2} interval={4}")
  @MethodSource("dueBoundaryMatrix")
  @DisplayName("Maintenance due boundaries match exact interval and compute nextCheckDelayMillis")
  void testMaintenanceDueBoundariesAndIntervalParsing(
      TableFormat format,
      TableActionClass actionClass,
      String actionName,
      String intervalKey,
      String intervalValue,
      Duration expectedInterval,
      CleanupTimestampField timestampField) {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    plugin.open(Collections.singletonMap(intervalKey, intervalValue));
    TableRuntime runtime = mockRuntime(format, true, true, true, true, true, true);
    assertEquals(
        Optional.of(expectedInterval), plugin.scheduleInterval(format, runtime, actionName));
    assertEquals(Optional.empty(), plugin.initialDelay(format, actionName));

    long intervalMs = expectedInterval.toMillis();
    long now = BASE_EVAL_TIME_MS;

    // 1. No prior cleanup timestamp -> due immediately
    when(runtime.getState(TableCleanupState.KEY)).thenReturn(new TableCleanupState());
    assertTrue(
        plugin
            .evaluate(
                ActionEvalContext.builder(runtime, actionClass)
                    .actionName(actionName)
                    .evaluateTimeMillis(now)
                    .build())
            .isNecessary());

    // 2. 1ms before due -> notNecessary with nextCheckDelayMillis == 1ms
    when(runtime.getState(TableCleanupState.KEY))
        .thenReturn(cleanupStateWith(timestampField, now - intervalMs + 1L));
    TableActionEvaluation oneMsEarly =
        plugin.evaluate(
            ActionEvalContext.builder(runtime, actionClass)
                .actionName(actionName)
                .evaluateTimeMillis(now)
                .build());
    assertFalse(oneMsEarly.isNecessary());
    assertEquals(1L, oneMsEarly.getNextCheckDelayMillis());

    // 3. Halfway through interval -> notNecessary with remaining delay
    long elapsed = intervalMs / 2L;
    when(runtime.getState(TableCleanupState.KEY))
        .thenReturn(cleanupStateWith(timestampField, now - elapsed));
    TableActionEvaluation midInterval =
        plugin.evaluate(
            ActionEvalContext.builder(runtime, actionClass)
                .actionName(actionName)
                .evaluateTimeMillis(now)
                .build());
    assertFalse(midInterval.isNecessary());
    assertEquals(intervalMs - elapsed, midInterval.getNextCheckDelayMillis());

    // 4. Exactly at due boundary -> necessary
    when(runtime.getState(TableCleanupState.KEY))
        .thenReturn(cleanupStateWith(timestampField, now - intervalMs));
    assertTrue(
        plugin
            .evaluate(
                ActionEvalContext.builder(runtime, actionClass)
                    .actionName(actionName)
                    .evaluateTimeMillis(now)
                    .build())
            .isNecessary());

    plugin.close();
  }

  @Test
  @DisplayName(
      "Sibling delay aggregation and auto-create-tags CleanupTimestampField.NONE / ActionScheduleState cadence")
  void testSiblingAggregationAndAutoCreateTagsCadenceContract() {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    Map<String, String> props = new LinkedHashMap<>();
    props.put(IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_INTERVAL_KEY, "1min");
    props.put(IcebergFormatLifecyclePlugin.EXPIRE_DATA_INTERVAL_KEY, "10min");
    props.put(IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_INTERVAL_KEY, "1min");
    plugin.open(props);

    long now = BASE_EVAL_TIME_MS;
    // Both expire-snapshots (remaining 500ms) and expire-data (remaining 5000ms) deferred,
    // auto-create-tags disabled -> class-level evaluate returns minimum nextCheckDelayMillis =
    // 500ms
    TableRuntime icebergNoTag =
        mockRuntime(TableFormat.ICEBERG, true, true, false, false, true, false);
    TableCleanupState deferredState =
        new TableCleanupState()
            .setLastSnapshotsExpiringTime(now - 59_500L)
            .setLastDataExpiringTime(now - 595_000L);
    when(icebergNoTag.getState(TableCleanupState.KEY)).thenReturn(deferredState);

    TableActionEvaluation classEval =
        plugin.evaluate(
            ActionEvalContext.builder(icebergNoTag, TableActionClass.EXPIRE_VERSIONS)
                .evaluateTimeMillis(now)
                .build());
    assertFalse(classEval.isNecessary());
    assertEquals(500L, classEval.getNextCheckDelayMillis());

    // auto-create-tags enabled on ICEBERG has CleanupTimestampField.NONE (cadence driven by AMS
    // ActionScheduleState.lastSuccessAtMs via scheduleInterval(1min), never TableCleanupState)
    TableRuntime icebergWithTag =
        mockRuntime(TableFormat.ICEBERG, true, true, false, false, true, true);
    when(icebergWithTag.getState(TableCleanupState.KEY)).thenReturn(deferredState);

    List<TableActionEvaluation> evalAll =
        plugin.evaluateAll(
            ActionEvalContext.builder(icebergWithTag, TableActionClass.EXPIRE_VERSIONS)
                .evaluateTimeMillis(now)
                .build());
    assertEquals(3, evalAll.size());
    TableActionEvaluation tagEval =
        evalAll.stream()
            .filter(
                e ->
                    e.isNecessary() && "auto-create-tags".equals(e.getDescriptor().getActionName()))
            .findFirst()
            .orElseThrow(AssertionError::new);
    TableActionPlan tagPlan =
        plugin.plan(
            ActionPlanContext.builder(icebergWithTag, tagEval.getDescriptor())
                .processId(201L)
                .admittedRequirement(tagEval.getExecutionRequirement())
                .build());
    assertTrue(tagPlan.isReady());
    assertEquals(CleanupTimestampField.NONE, tagPlan.getLocalMaintenanceSpec().getTimestampField());
    assertEquals(
        StandardMaintenanceOp.AUTO_CREATE_TAGS, tagPlan.getLocalMaintenanceSpec().getStandardOp());
    assertEquals(
        Optional.of(Duration.ofMinutes(1)),
        plugin.scheduleInterval(TableFormat.ICEBERG, icebergWithTag, "auto-create-tags"));

    // Mixed formats must never emit auto-create-tags even when tag.auto-create.enabled=true
    for (TableFormat mixedFormat :
        Arrays.asList(TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE)) {
      TableRuntime mixedWithTag = mockRuntime(mixedFormat, true, false, false, false, false, true);
      assertTrue(
          plugin
              .evaluateAll(
                  ActionEvalContext.builder(mixedWithTag, TableActionClass.EXPIRE_VERSIONS)
                      .evaluateTimeMillis(now)
                      .build())
              .stream()
              .noneMatch(
                  e ->
                      e.getDescriptor() != null
                          && "auto-create-tags".equals(e.getDescriptor().getActionName())));
    }
    plugin.close();
  }

  @Test
  @DisplayName(
      "VersionPin retention: retentionOrderMillis > 0 caps expiration safely while retentionOrderMillis == 0 defers without advancing watermark")
  void testVersionPinRetentionSemanticsPositiveVsZeroOrder(@TempDir Path tempDir) throws Exception {
    // 1. Positive retentionOrderMillis protects pinned snap2 while allowing older snap1 to expire
    IcebergTable icebergAmoroTable = createHadoopIcebergTable(tempDir, "iceberg_pin_positive");
    Table icebergTable = icebergAmoroTable.originalTable();
    long snap1 = commitWithDistinctTimestamp(icebergTable, tempDir, "p1.parquet", 0L);
    long ts1 = icebergTable.snapshot(snap1).timestampMillis();
    long snap2Pinned = commitWithDistinctTimestamp(icebergTable, tempDir, "p2.parquet", ts1);
    long ts2 = icebergTable.snapshot(snap2Pinned).timestampMillis();
    long snap3Latest = commitWithDistinctTimestamp(icebergTable, tempDir, "p3.parquet", ts2);
    long ts3 = icebergTable.snapshot(snap3Latest).timestampMillis();

    VersionPin positivePin =
        VersionPin.of(
            11L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.DEFAULT_DOMAIN,
            snap2Pinned,
            ts2,
            ts2);
    assertEquals(
        ts2 - 1L,
        VersionPinRetentionGuard.effectiveExpireOlderThan(
            icebergTable,
            ts3 + 60_000L,
            Collections.singletonList(positivePin),
            TableVersionStamp.DEFAULT_DOMAIN));

    IcebergTableMaintainer maintainer =
        new IcebergTableMaintainer(
            icebergTable, icebergAmoroTable.id(), testMaintainerContext(true, 1, 0L, 0L));
    maintainer.expireSnapshots(ts3 + 60_000L, 1, Collections.singletonList(positivePin));
    icebergTable.refresh();
    assertNull(icebergTable.snapshot(snap1), "Older snap1 before pin retention must expire");
    assertNotNull(icebergTable.snapshot(snap2Pinned), "Pinned snap2 must be retained");
    assertNotNull(icebergTable.snapshot(snap3Latest), "Current snap3 must be retained");

    // 2. Conservative retentionOrderMillis == 0 clamps cutoff to -1L and signals SKIPPED_DEFERRED
    long snap4Latest = commitWithDistinctTimestamp(icebergTable, tempDir, "p4.parquet", ts3);
    long ts4 = icebergTable.snapshot(snap4Latest).timestampMillis();
    VersionPin zeroOrderPin =
        VersionPin.of(
            12L,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.DEFAULT_DOMAIN,
            snap3Latest,
            0L,
            0L);
    assertEquals(
        -1L,
        VersionPinRetentionGuard.effectiveExpireOlderThan(
            icebergTable,
            ts4 + 60_000L,
            Collections.singletonList(zeroOrderPin),
            TableVersionStamp.DEFAULT_DOMAIN));

    AtomicReference<List<VersionPin>> activePins =
        new AtomicReference<>(Collections.singletonList(zeroOrderPin));
    TableMaintainerContext pinContext =
        contextWithPins(testMaintainerContext(true, 1, 0L, 0L), activePins);
    IcebergTableMaintainer guardedMaintainer =
        new IcebergTableMaintainer(icebergTable, icebergAmoroTable.id(), pinContext);

    Map<String, String> deferredSummary = guardedMaintainer.expireSnapshots();
    assertEquals("0", deferredSummary.get("snapshot-files-cleaned"));
    assertEquals(
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED,
        deferredSummary.get(IcebergTableMaintainer.OUTCOME_KEY));
    icebergTable.refresh();
    assertNotNull(icebergTable.snapshot(snap2Pinned), "Deferred run must not expire snap2");
    assertNotNull(icebergTable.snapshot(snap3Latest), "Deferred run must not expire pinned snap3");

    // Releasing zero-order pin clears SKIPPED_DEFERRED so watermark can advance cleanly
    activePins.set(Collections.emptyList());
    Thread.sleep(2L);
    Map<String, String> clearedSummary = guardedMaintainer.expireSnapshots();
    assertNull(clearedSummary.get(IcebergTableMaintainer.OUTCOME_KEY));
    icebergTable.refresh();
    assertNull(icebergTable.snapshot(snap2Pinned));
    assertNull(icebergTable.snapshot(snap3Latest));
    assertNotNull(icebergTable.snapshot(snap4Latest));

    // Empty no-op after cleanup must NOT emit SKIPPED_DEFERRED
    Map<String, String> emptySummary = guardedMaintainer.expireSnapshots();
    assertEquals("0", emptySummary.get("snapshot-files-cleaned"));
    assertNull(emptySummary.get(IcebergTableMaintainer.OUTCOME_KEY));

    // 3. Mixed keyed table with retentionOrderMillis == 0 on both BASE and CHANGE stores
    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "mixed_pin_equiv");
    long base1 = commitWithDistinctTimestamp(keyedTable.baseTable(), tempDir, "mb1.parquet", 0L);
    long base2Pinned =
        commitWithDistinctTimestamp(
            keyedTable.baseTable(),
            tempDir,
            "mb2.parquet",
            keyedTable.baseTable().snapshot(base1).timestampMillis());
    commitWithDistinctTimestamp(
        keyedTable.baseTable(),
        tempDir,
        "mb3.parquet",
        keyedTable.baseTable().snapshot(base2Pinned).timestampMillis());

    VersionPin mixedZeroPin =
        VersionPin.of(
            21L, TableActionClass.REWRITE_DATA, TableVersionStamp.BASE_DOMAIN, base2Pinned, 0L, 0L);
    AtomicReference<List<VersionPin>> mixedPins =
        new AtomicReference<>(Collections.singletonList(mixedZeroPin));
    MixedTableMaintainer mixedMaintainer =
        new MixedTableMaintainer(
            keyedTable, contextWithPins(testMaintainerContext(true, 1, 0L, 0L), mixedPins));
    Map<String, String> mixedDeferred = mixedMaintainer.expireSnapshots();
    assertEquals(
        IcebergTableMaintainer.OUTCOME_SKIPPED_DEFERRED,
        mixedDeferred.get(IcebergTableMaintainer.OUTCOME_KEY));
    keyedTable.refresh();
    assertNotNull(keyedTable.baseTable().snapshot(base1));
    assertNotNull(keyedTable.baseTable().snapshot(base2Pinned));

    // 4. Aggressive branch maxSnapshotAgeMs fails closed in VersionPinRetentionGuard
    icebergTable
        .manageSnapshots()
        .setMaxSnapshotAgeMs("main", 1L)
        .setMinSnapshotsToKeep("main", 1)
        .commit();
    assertFalse(
        VersionPinRetentionGuard.canSafelyExpireSnapshots(
            icebergTable,
            ts4 - 1L,
            Collections.singletonList(
                VersionPin.of(
                    31L,
                    TableActionClass.REWRITE_DATA,
                    TableVersionStamp.DEFAULT_DOMAIN,
                    snap4Latest,
                    ts4,
                    ts4)),
            TableVersionStamp.DEFAULT_DOMAIN));
  }

  @Test
  @DisplayName(
      "sync-hive-tables executes via LOCAL_AMS_MAINTENANCE and fails loud via MixedHiveExtensionLoader.require()")
  void testSyncHiveTablesFailLoudContract() {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();

    // Default disabled state excludes SYNC_METADATA
    plugin.open(Collections.emptyMap());
    TableRuntime mixedHive =
        mockRuntime(TableFormat.MIXED_HIVE, true, false, false, false, false, false);
    assertFalse(
        plugin
            .supportedActionClasses(TableFormat.MIXED_HIVE)
            .contains(TableActionClass.SYNC_METADATA));
    assertFalse(
        plugin
            .evaluate(
                ActionEvalContext.builder(mixedHive, TableActionClass.SYNC_METADATA)
                    .actionName("sync-hive-tables")
                    .evaluateTimeMillis(BASE_EVAL_TIME_MS)
                    .build())
            .isNecessary());

    // Enabled state emits LOCAL_AMS_MAINTENANCE custom task invoking
    // MixedHiveExtensionLoader.require()
    plugin.open(
        Collections.singletonMap(
            IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "true"));
    TableActionEvaluation eval =
        plugin.evaluate(
            ActionEvalContext.builder(mixedHive, TableActionClass.SYNC_METADATA)
                .actionName("sync-hive-tables")
                .evaluateTimeMillis(BASE_EVAL_TIME_MS)
                .build());
    assertTrue(eval.isNecessary());
    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(mixedHive, eval.getDescriptor())
                .processId(301L)
                .admittedRequirement(eval.getExecutionRequirement())
                .build());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, plan.getMode());
    LocalMaintenanceSpec spec = plan.getLocalMaintenanceSpec();
    assertNotNull(spec);
    assertNotNull(spec.getCustomTask());

    ServerTableIdentifier mixedHiveId = mixedHive.getTableIdentifier();
    LocalActionExecutionContext execCtx = mock(LocalActionExecutionContext.class);
    when(execCtx.getTableIdentifier()).thenReturn(mixedHiveId);
    when(execCtx.isCancelled()).thenReturn(false);

    IllegalStateException missingExtension =
        assertThrows(IllegalStateException.class, () -> spec.getCustomTask().execute(execCtx));
    assertTrue(
        missingExtension.getMessage() != null
            && missingExtension.getMessage().contains("MixedHiveExtension"),
        () ->
            "Expected MixedHiveExtension fail-loud message, got: " + missingExtension.getMessage());

    when(execCtx.isCancelled()).thenReturn(true);
    assertThrows(CancellationException.class, () -> spec.getCustomTask().execute(execCtx));
    plugin.close();
  }

  @Test
  @DisplayName(
      "REWRITE_DATA equivalence on ICEBERG & MIXED_ICEBERG and strict discrimination of failures vs empty no-ops")
  void testRewriteDataEquivalenceAndFailureVsEmptyNoOp(@TempDir Path tempDir) throws Exception {
    IcebergFormatLifecyclePlugin plugin = new IcebergFormatLifecyclePlugin();
    plugin.open(Collections.emptyMap());

    // 1. ICEBERG REWRITE_DATA: evaluate -> plan -> UnKeyedTableCommit -> probe PUBLISHED
    IcebergTable icebergTable = createHadoopIcebergTable(tempDir, "equiv_rewrite_iceberg");
    icebergTable
        .originalTable()
        .newAppend()
        .appendFile(dummyDataFile(tempDir, "i1.parquet"))
        .appendFile(dummyDataFile(tempDir, "i2.parquet"))
        .commit();
    long icebergSnap = icebergTable.originalTable().currentSnapshot().snapshotId();

    OptimizingConfig optCfg = minorOptimizingConfig();
    TableRuntime icebergRuntime =
        mockRewriteRuntime(
            TableFormat.ICEBERG, "equiv_rewrite_iceberg", icebergTable, optCfg, icebergSnap, -1L);
    TableActionEvaluation icebergEval =
        plugin.evaluate(
            ActionEvalContext.builder(icebergRuntime, TableActionClass.REWRITE_DATA).build());
    assertTrue(icebergEval.isNecessary());
    TableActionPlan icebergPlan =
        plugin.plan(
            ActionPlanContext.builder(icebergRuntime, icebergEval.getDescriptor())
                .processId(401L)
                .expectedPinnedVersion(icebergEval.getPinVersion())
                .admittedRequirement(ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL))
                .build());
    assertTrue(icebergPlan.isReady());
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, icebergPlan.getMode());
    assertEquals(OptimizingType.MINOR, icebergPlan.getOptimizingType());

    RewriteStageTask icebergTask = (RewriteStageTask) icebergPlan.getTasks().get(0);
    icebergTask.setOutputBytes(
        SerializationUtil.simpleSerialize(
                new RewriteFilesOutput(
                    new DataFile[] {dummyDataFile(tempDir, "i_rewritten.parquet")},
                    new DeleteFile[0],
                    Collections.emptyMap()))
            .array());
    String icebergToken = CommitReceipt.defaultCommitToken(401L);
    TableOptimizingCommitter icebergCommitter =
        plugin
            .createCommitter(
                ActionCommitContext.builder(icebergTable, icebergEval.getDescriptor())
                    .processId(401L)
                    .commitToken(icebergToken)
                    .targetVersionId(icebergSnap)
                    .successTasks(Collections.singletonList(icebergTask))
                    .build())
            .orElseThrow(AssertionError::new);
    assertTrue(icebergCommitter instanceof UnKeyedTableCommit);
    icebergCommitter.commit();
    assertEquals(
        ProbeOutcome.PUBLISHED,
        plugin
            .publicationProbe(TableFormat.ICEBERG)
            .probe(icebergTable, CommitReceipt.empty(401L, 1L, icebergToken, 100L)));

    // 2. MIXED_ICEBERG Keyed REWRITE_DATA: committer is KeyedTableCommit & publication probe works
    KeyedTable keyedTable = createHadoopMixedKeyedTable(tempDir, "equiv_rewrite_mixed");
    MixedTable mixedWrapper = new MixedTable(keyedTable, TableFormat.MIXED_ICEBERG);
    keyedTable.baseTable().newAppend().appendFile(dummyDataFile(tempDir, "m_b1.parquet")).commit();
    long mixedBaseSnap = keyedTable.baseTable().currentSnapshot().snapshotId();

    TableRuntime mixedRuntime =
        mockRewriteRuntime(
            TableFormat.MIXED_ICEBERG,
            "equiv_rewrite_mixed",
            mixedWrapper,
            optCfg,
            mixedBaseSnap,
            -1L);
    TableActionEvaluation mixedEval =
        plugin.evaluate(
            ActionEvalContext.builder(mixedRuntime, TableActionClass.REWRITE_DATA).build());
    assertTrue(mixedEval.isNecessary());
    assertEquals(
        mixedBaseSnap,
        mixedEval.getPinVersion().versionOf(TableVersionStamp.BASE_DOMAIN).get().longValue());
    TableOptimizingCommitter mixedCommitter =
        plugin
            .createCommitter(
                ActionCommitContext.builder(mixedWrapper, mixedEval.getDescriptor())
                    .processId(402L)
                    .commitToken(CommitReceipt.defaultCommitToken(402L))
                    .targetVersionId(mixedBaseSnap)
                    .successTasks(Collections.emptyList())
                    .build())
            .orElseThrow(AssertionError::new);
    assertTrue(mixedCommitter instanceof KeyedTableCommit);

    // 3. Empty no-op when optimizing is disabled vs failure propagation when table load is invalid
    TableRuntime disabledRuntime =
        mockRuntime(TableFormat.ICEBERG, false, false, false, false, false, false);
    ActionDescriptor rewriteDesc =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .build();
    TableActionPlan emptyNoOp =
        plugin.plan(
            ActionPlanContext.builder(disabledRuntime, rewriteDesc)
                .processId(403L)
                .admittedRequirement(ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL))
                .build());
    assertFalse(emptyNoOp.isReady());
    assertFalse(emptyNoOp.isReplanRequired());
    assertTrue(emptyNoOp.getTasks().isEmpty());

    TableRuntime brokenLoadRuntime =
        mockRuntime(TableFormat.ICEBERG, true, false, false, false, false, false);
    when(brokenLoadRuntime.loadTable()).thenReturn(null);
    assertThrows(
        IllegalStateException.class,
        () ->
            plugin.plan(
                ActionPlanContext.builder(brokenLoadRuntime, rewriteDesc)
                    .processId(404L)
                    .admittedRequirement(
                        ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL))
                    .build()));

    // 4. Maintainers & VersionPinRetentionGuard propagate errors (never collapsed into empty
    // no-ops)
    Table brokenRefs = mock(Table.class);
    when(brokenRefs.refs()).thenThrow(new IllegalStateException("catalog refs unavailable"));
    assertThrows(
        IllegalStateException.class,
        () ->
            VersionPinRetentionGuard.canSafelyExpireSnapshots(
                brokenRefs,
                100L,
                Collections.singletonList(
                    VersionPin.of(
                        1L,
                        TableActionClass.REWRITE_DATA,
                        TableVersionStamp.DEFAULT_DOMAIN,
                        5L,
                        10L,
                        10L)),
                TableVersionStamp.DEFAULT_DOMAIN));

    IcebergTable danglingTable = createHadoopIcebergTable(tempDir, "dangling_failure_check");
    Table rawDangling = danglingTable.originalTable();
    DataFile liveData = dummyDataFile(tempDir, "live_d.parquet");
    DeleteFile danglingDelete =
        FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
            .ofPositionDeletes()
            .withPath(tempDir.resolve("dangling_d.parquet").toString())
            .withFileSizeInBytes(64L)
            .withRecordCount(1L)
            .build();
    rawDangling.newRowDelta().addRows(liveData).addDeletes(danglingDelete).commit();
    rawDangling.newDelete().deleteFile(liveData).commit();
    Table spyDangling = spy(rawDangling);
    RewriteFiles failingRewrite = mock(RewriteFiles.class);
    when(failingRewrite.rewriteFiles(any(), any(), any(), any())).thenReturn(failingRewrite);
    when(failingRewrite.set(any(), any())).thenReturn(failingRewrite);
    doThrow(new ValidationException("dangling commit conflict")).when(failingRewrite).commit();
    when(spyDangling.newRewrite()).thenReturn(failingRewrite);
    TableConfiguration danglingCfg = new TableConfiguration();
    danglingCfg.setDeleteDanglingDeleteFilesEnabled(true);
    IcebergTableMaintainer failingDanglingMaintainer =
        new IcebergTableMaintainer(spyDangling, danglingTable.id(), contextWithConfig(danglingCfg));
    assertThrows(ValidationException.class, failingDanglingMaintainer::cleanDanglingDeleteFiles);

    // Mixed change delete commit failure propagates rather than returning empty summary
    DataFile oldChangeFile =
        DataFiles.builder(keyedTable.spec())
            .withPath(tempDir.resolve("1-I-0-00001-0-00-1.parquet").toString())
            .withFileSizeInBytes(128L)
            .withRecordCount(10L)
            .build();
    keyedTable.changeTable().newAppend().appendFile(oldChangeFile).commit();
    Thread.sleep(5L);
    OverwriteBaseFiles advanceSeq = new OverwriteBaseFiles(keyedTable);
    advanceSeq.addFile(dummyDataFile(tempDir, "mixed_seq_adv.parquet"));
    advanceSeq.updateOptimizedSequence(TablePropertyUtil.EMPTY_STRUCT, 999L);
    advanceSeq.commit();
    KeyedTable spiedKeyed = spy(keyedTable);
    org.apache.amoro.table.ChangeTable spiedChange = spy(keyedTable.changeTable());
    DeleteFiles failingDelete = mock(DeleteFiles.class);
    when(failingDelete.deleteFile(any(DataFile.class))).thenReturn(failingDelete);
    doThrow(new IllegalStateException("change delete failure")).when(failingDelete).commit();
    when(spiedChange.newDelete()).thenReturn(failingDelete);
    when(spiedKeyed.changeTable()).thenReturn(spiedChange);
    MixedTableMaintainer failingMixed =
        new MixedTableMaintainer(spiedKeyed, testMaintainerContext(true, 1, 0L, 0L));
    assertThrows(IllegalStateException.class, failingMixed::expireSnapshots);

    // Empty expireData with valid config returns 0-cleaned no-op, whereas commit error throws
    Table tsTable =
        new HadoopTables(new Configuration())
            .create(
                new Schema(
                    Types.NestedField.required(1, "id", Types.LongType.get()),
                    Types.NestedField.required(2, "ts", Types.TimestampType.withoutZone())),
                PartitionSpec.unpartitioned(),
                tempDir.resolve("expire_data_fail").toUri().toString());
    DataFile oldTsFile =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(tempDir.resolve("old_ts.parquet").toString())
            .withFileSizeInBytes(128L)
            .withRecordCount(5L)
            .withMetrics(
                new Metrics(
                    5L,
                    null,
                    null,
                    null,
                    null,
                    Collections.singletonMap(2, ByteBuffer.allocate(8)),
                    Collections.singletonMap(2, ByteBuffer.allocate(8))))
            .build();
    tsTable.newAppend().appendFile(oldTsFile).commit();
    Table spyTsTable = spy(tsTable);
    DeleteFiles failingExpireDelete = mock(DeleteFiles.class);
    when(failingExpireDelete.deleteFile(any(DataFile.class))).thenReturn(failingExpireDelete);
    when(failingExpireDelete.set(any(), any())).thenReturn(failingExpireDelete);
    doThrow(new RuntimeException("expireData failure")).when(failingExpireDelete).commit();
    when(spyTsTable.newDelete()).thenReturn(failingExpireDelete);
    DataExpirationConfig expireCfg = new DataExpirationConfig();
    expireCfg.setEnabled(true);
    expireCfg.setExpirationField("ts");
    expireCfg.setExpirationLevel(DataExpirationConfig.ExpireLevel.FILE);
    expireCfg.setDateTimePattern("yyyy-MM-dd");
    expireCfg.setNumberDateFormat(IcebergTableMaintainer.EXPIRE_TIMESTAMP_MS);
    expireCfg.setRetentionTime(1000L);
    expireCfg.setBaseOnRule(DataExpirationConfig.BaseOnRule.CURRENT_TIME);
    TableConfiguration tsTableCfg = new TableConfiguration();
    tsTableCfg.setExpiringDataConfig(expireCfg);
    IcebergTableMaintainer failingExpireData =
        new IcebergTableMaintainer(spyTsTable, danglingTable.id(), contextWithConfig(tsTableCfg));
    assertThrows(RuntimeException.class, failingExpireData::expireData);

    plugin.close();
  }

  private static TableCleanupState cleanupStateWith(CleanupTimestampField field, long timestamp) {
    TableCleanupState state = new TableCleanupState();
    switch (field) {
      case LAST_SNAPSHOTS_EXPIRING_TIME:
        return state.setLastSnapshotsExpiringTime(timestamp);
      case LAST_ORPHAN_FILES_CLEAN_TIME:
        return state.setLastOrphanFilesCleanTime(timestamp);
      case LAST_DANGLING_DELETE_FILES_CLEAN_TIME:
        return state.setLastDanglingDeleteFilesCleanTime(timestamp);
      case LAST_DATA_EXPIRING_TIME:
        return state.setLastDataExpiringTime(timestamp);
      default:
        return state;
    }
  }

  private static TableRuntime mockRuntime(
      TableFormat format,
      boolean optimizingEnabled,
      boolean expireSnapshotEnabled,
      boolean cleanOrphanEnabled,
      boolean cleanDanglingEnabled,
      boolean expireDataEnabled,
      boolean autoCreateTag) {
    TableConfiguration cfg = new TableConfiguration();
    OptimizingConfig opt = new OptimizingConfig();
    opt.setEnabled(optimizingEnabled);
    cfg.setOptimizingConfig(opt);
    cfg.setExpireSnapshotEnabled(expireSnapshotEnabled);
    cfg.setCleanOrphanEnabled(cleanOrphanEnabled);
    cfg.setDeleteDanglingDeleteFilesEnabled(cleanDanglingEnabled);
    DataExpirationConfig dataCfg = new DataExpirationConfig();
    dataCfg.setEnabled(expireDataEnabled);
    cfg.setExpiringDataConfig(dataCfg);
    TagConfiguration tagCfg = new TagConfiguration();
    tagCfg.setAutoCreateTag(autoCreateTag);
    cfg.setTagConfiguration(tagCfg);

    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getFormat()).thenReturn(format);
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(1L, "cat", "db", "tbl_" + format.name(), format));
    when(runtime.getTableConfiguration()).thenReturn(cfg);
    when(runtime.getState(TableCleanupState.KEY)).thenReturn(new TableCleanupState());
    return runtime;
  }

  private static TableRuntime mockRewriteRuntime(
      TableFormat format,
      String name,
      AmoroTable<?> table,
      OptimizingConfig optCfg,
      long baseSnapId,
      long changeSnapId) {
    TableConfiguration cfg = new TableConfiguration();
    cfg.setOptimizingConfig(optCfg);
    TableRuntime runtime =
        mock(TableRuntime.class, withSettings().extraInterfaces(OptimizationContext.class));
    when(runtime.getFormat()).thenReturn(format);
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(1L, "cat", "db", name, format));
    when(runtime.getTableConfiguration()).thenReturn(cfg);
    when(runtime.loadTable()).thenAnswer(inv -> table);
    OptimizationContext optCtx = (OptimizationContext) runtime;
    when(optCtx.getOptimizingConfig()).thenReturn(optCfg);
    when(optCtx.getCurrentSnapshotId()).thenReturn(baseSnapId);
    when(optCtx.getCurrentChangeSnapshotId()).thenReturn(changeSnapId);
    return runtime;
  }

  private static OptimizingConfig minorOptimizingConfig() {
    OptimizingConfig optimizingConfig = new OptimizingConfig();
    optimizingConfig.setEnabled(true);
    optimizingConfig.setTargetSize(64 * 1024 * 1024L);
    optimizingConfig.setMaxTaskSize(128 * 1024 * 1024L);
    optimizingConfig.setMaxFileCount(10_000);
    optimizingConfig.setOpenFileCost(4 * 1024 * 1024L);
    optimizingConfig.setFragmentRatio(8);
    optimizingConfig.setMinTargetSizeRatio(0.75D);
    optimizingConfig.setMinorLeastFileCount(2);
    optimizingConfig.setMinorLeastInterval(0);
    optimizingConfig.setMajorDuplicateRatio(0.2D);
    optimizingConfig.setFullTriggerInterval(-1);
    optimizingConfig.setMaxExecuteRetryCount(3);
    return optimizingConfig;
  }

  private static IcebergTable createHadoopIcebergTable(Path tempDir, String name) {
    String location = tempDir.resolve(name).toUri().toString();
    HadoopTables tables = new HadoopTables(new Configuration());
    Table raw = tables.create(TEST_SCHEMA, PartitionSpec.unpartitioned(), location);
    return IcebergTable.newIcebergTable(
        TableIdentifier.of("test_iceberg", "db1", name),
        raw,
        TableMetaStore.EMPTY,
        Collections.emptyMap());
  }

  private static KeyedTable createHadoopMixedKeyedTable(Path tempDir, String name) {
    Map<String, String> catalogProps = new HashMap<>();
    catalogProps.put(
        CatalogMetaProperties.KEY_WAREHOUSE, tempDir.resolve(name + "_wh").toUri().toString());
    catalogProps.put(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogMetaProperties.CATALOG_TYPE_HADOOP);
    catalogProps.put(CatalogMetaProperties.TABLE_FORMATS, TableFormat.MIXED_ICEBERG.name());
    MixedFormatCatalog catalog =
        CatalogLoader.createCatalog(
            "test_mixed_" + name,
            CatalogMetaProperties.CATALOG_TYPE_HADOOP,
            catalogProps,
            TableMetaStore.EMPTY);
    catalog.createDatabase("db1");
    return catalog
        .newTableBuilder(TableIdentifier.of(catalog.name(), "db1", name), TEST_SCHEMA)
        .withPrimaryKeySpec(PrimaryKeySpec.builderFor(TEST_SCHEMA).addColumn("id").build())
        .create()
        .asKeyedTable();
  }

  private static DataFile dummyDataFile(Path tempDir, String filename) {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(tempDir.resolve(filename).toString())
        .withFileSizeInBytes(128L)
        .withRecordCount(10L)
        .build();
  }

  private static long commitWithDistinctTimestamp(
      Table table, Path tempDir, String filename, long minPreviousTimestamp)
      throws InterruptedException {
    while (System.currentTimeMillis() <= minPreviousTimestamp) {
      Thread.sleep(2L);
    }
    AppendFiles append = table.newAppend();
    append.appendFile(dummyDataFile(tempDir, filename));
    append.commit();
    return table.currentSnapshot().snapshotId();
  }

  private static TableMaintainerContext contextWithConfig(TableConfiguration config) {
    return new TableMaintainerContext() {
      @Override
      public TableConfiguration getTableConfiguration() {
        return config;
      }

      @Override
      public MaintainerMetrics getMetrics() {
        return MaintainerMetrics.NOOP;
      }

      @Override
      public OptimizingInfo getOptimizingInfo() {
        return OptimizingInfo.EMPTY;
      }

      @Override
      public Set<String> getHiveLocationPaths() {
        return Collections.emptySet();
      }
    };
  }

  private static TableMaintainerContext contextWithPins(
      TableMaintainerContext baseTemplate, AtomicReference<List<VersionPin>> activePins) {
    return new TableMaintainerContext() {
      @Override
      public TableConfiguration getTableConfiguration() {
        return baseTemplate.getTableConfiguration();
      }

      @Override
      public MaintainerMetrics getMetrics() {
        return baseTemplate.getMetrics();
      }

      @Override
      public OptimizingInfo getOptimizingInfo() {
        return OptimizingInfo.EMPTY;
      }

      @Override
      public Set<String> getHiveLocationPaths() {
        return Collections.emptySet();
      }

      @Override
      public List<VersionPin> getActiveVersionPins() {
        return activePins.get();
      }
    };
  }

  private static TableMaintainerContext testMaintainerContext(
      boolean expireEnabled, int minCount, long snapshotTtlMinutes, long changeTtlMinutes) {
    TableConfiguration config = new TableConfiguration();
    config.setExpireSnapshotEnabled(expireEnabled);
    config.setSnapshotMinCount(minCount);
    config.setSnapshotTTLMinutes(snapshotTtlMinutes);
    config.setChangeDataTTLMinutes(changeTtlMinutes);
    config.setExpiringDataConfig(new DataExpirationConfig());
    config.setTagConfiguration(new TagConfiguration());
    return contextWithConfig(config);
  }
}
