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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.Action;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.TableFormat;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.maintainer.MaintainerMetrics;
import org.apache.amoro.maintainer.OptimizingInfo;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.properties.HiveTableProperties;
import org.apache.amoro.properties.MetaTableProperties;
import org.apache.amoro.table.FormatPendingInput;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.blocker.RenewableBlocker;
import org.apache.amoro.utils.CompatiblePropertyUtil;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/** Unit tests for PR-08 common models, constants, and multi-format decoupling SPIs. */
public class TestDecouplingSpiAndModels {

  private static final class DummyInput extends BaseOptimizingInput {
    private static final long serialVersionUID = 1L;
  }

  private static final class DummyOutput {}

  private static final class UnregisteredSibling {}

  private static final class DummySummary implements TaskMetricsSummary {
    @Override
    public Map<String, String> summaryAsMap(boolean onlyBasic) {
      return Collections.emptyMap();
    }
  }

  private static final class DummyDescriptor
      extends StagedTaskDescriptor<DummyInput, DummyOutput, DummySummary> {
    @Override
    protected void calculateSummary() {
      this.summary = new DummySummary();
    }

    @Override
    protected DummyOutput deserializeOutput(byte[] outputBytes) {
      return new DummyOutput();
    }

    @Override
    public TaskMetricsSummary toMetricsSummary() {
      return summary == null ? new DummySummary() : summary;
    }
  }

  @Test
  public void testFormatPendingInputEmptyAndBreakdownDefaults() {
    FormatPendingInput empty = FormatPendingInput.EMPTY;
    assertEquals(0L, empty.getDataFileSize());
    assertEquals(0, empty.getDataFileCount());
    assertEquals(0L, empty.getTotalFileSize());
    assertEquals(0, empty.getTotalFileCount());
    assertEquals(0L, empty.getTotalFileRecords());
    assertEquals(-1, empty.getHealthScore());
    assertFalse(empty.hasDetailedBreakdown());
    assertEquals(0L, empty.getDataFileRecords());
    assertEquals(0, empty.getEqualityDeleteFileCount());
    assertEquals(0L, empty.getEqualityDeleteBytes());
    assertEquals(0L, empty.getEqualityDeleteFileRecords());
    assertEquals(0, empty.getPositionalDeleteFileCount());
    assertEquals(0L, empty.getPositionalDeleteBytes());
    assertEquals(0L, empty.getPositionalDeleteFileRecords());
    assertEquals(0, empty.getDanglingDeleteFileCount());
    assertEquals(0, empty.getSmallFileScore());
    assertEquals(0, empty.getEqualityDeleteScore());
    assertEquals(0, empty.getPositionalDeleteScore());

    StateKey<FormatPendingInput.EmptyFormatPendingInput> key =
        StateKey.stateKey("pending_input")
            .jsonType(FormatPendingInput.EmptyFormatPendingInput.class)
            .defaultValue((FormatPendingInput.EmptyFormatPendingInput) empty);
    String json = key.serialize((FormatPendingInput.EmptyFormatPendingInput) empty);
    assertEquals(empty, key.deserialize(json));
  }

  @Test
  public void testCommonConstantsAndPromotedProperties() {
    assertEquals("paimon.partition-display", TaskProperties.PARTITION_DISPLAY);
    assertSame(Action.SYSTEM, IcebergActions.SYSTEM);
    assertEquals("SYSTEM", Action.SYSTEM.getName());

    assertEquals("write.format.default", TableProperties.DEFAULT_FILE_FORMAT);
    assertEquals("parquet", TableProperties.DEFAULT_FILE_FORMAT_DEFAULT);
    assertEquals("write.target-file-size-bytes", TableProperties.WRITE_TARGET_FILE_SIZE_BYTES);
    assertEquals("write.distribution-mode", TableProperties.WRITE_DISTRIBUTION_MODE);
    assertEquals("none", TableProperties.WRITE_DISTRIBUTION_MODE_NONE);
    assertEquals("hash", TableProperties.WRITE_DISTRIBUTION_MODE_HASH);
    assertEquals("range", TableProperties.WRITE_DISTRIBUTION_MODE_RANGE);
    assertEquals("read.split.target-size", TableProperties.SPLIT_SIZE);
    assertEquals("read.split.planning-lookback", TableProperties.SPLIT_LOOKBACK);
    assertEquals("read.split.open-file-cost", TableProperties.SPLIT_OPEN_FILE_COST);
    assertEquals("_ingest_time", TableProperties.TABLE_EVENT_TIME_FIELD_DEFAULT);
    assertEquals("TIMESTAMP_MS", TableProperties.TABLE_EVENT_TIME_NUMBER_FORMAT_DEFAULT);
    assertTrue(TableProperties.READ_PROTECTED_PROPERTIES.contains("schema.name-mapping.default"));
    assertTrue(TableProperties.READ_PROTECTED_PROPERTIES.contains("format-version"));
    assertTrue(TableProperties.WRITE_PROTECTED_PROPERTIES.contains("schema.name-mapping.default"));
    assertTrue(TableProperties.WRITE_PROTECTED_PROPERTIES.contains("format-version"));

    assertEquals("base", MetaTableProperties.LOCATION_KEY_BASE);
    assertEquals("arctic.enabled", HiveTableProperties.MIXED_TABLE_FLAG);
    assertEquals("blocker.timeout", RenewableBlocker.BLOCKER_TIMEOUT);

    Map<String, String> props = new HashMap<>();
    props.put("b", "true");
    props.put("i", "42");
    props.put("l", "999");
    props.put("d", "0.25");
    props.put("s", "hello");
    assertTrue(CompatiblePropertyUtil.propertyAsBoolean(props, "b", false));
    assertEquals(42, CompatiblePropertyUtil.propertyAsInt(props, "i", 0));
    assertEquals(999L, CompatiblePropertyUtil.propertyAsLong(props, "l", 0L));
    assertEquals(0.25, CompatiblePropertyUtil.propertyAsDouble(props, "d", 0.0));
    assertEquals("hello", CompatiblePropertyUtil.propertyAsString(props, "s", ""));
  }

  @Test
  public void testTaskRecoveryCodecAndProviderDefaults() {
    TaskRecoveryCodec codec =
        TaskRecoveryCodec.builder(
                DummyDescriptor.class, DummyInput.class, DummyOutput.class, DummySummary.class)
            .tolerantReadOnlyOutput(true)
            .allowDeserializationClass(String.class)
            .allowDeserializationClass(byte.class)
            .build();

    assertEquals(DummyDescriptor.class, codec.descriptorClass());
    assertEquals(DummyInput.class, codec.inputClass());
    assertEquals(DummyOutput.class, codec.outputClass());
    assertEquals(DummySummary.class, codec.summaryClass());
    assertTrue(codec.isTolerantReadOnlyOutput());

    // Exact registered classes and valid JVM array descriptors are accepted.
    assertTrue(codec.isClassAllowed(DummyDescriptor.class.getName()));
    assertTrue(codec.isClassAllowed(DummyInput.class.getName()));
    assertTrue(codec.isClassAllowed(DummyOutput.class.getName()));
    assertTrue(codec.isClassAllowed(DummySummary.class.getName()));
    assertTrue(codec.isClassAllowed(String.class.getName()));
    assertTrue(codec.isClassAllowed("[L" + DummyInput.class.getName() + ";"));
    assertTrue(codec.isClassAllowed("[[L" + DummyInput.class.getName() + ";"));
    assertTrue(codec.isClassAllowed("[Ljava.lang.String;"));
    assertTrue(codec.isClassAllowed("[B"));
    assertTrue(codec.isClassAllowed("[[B"));

    // Unregistered sibling classes in the same package/enclosing class and their arrays are
    // rejected.
    assertFalse(codec.isClassAllowed(UnregisteredSibling.class.getName()));
    assertFalse(codec.isClassAllowed("[L" + UnregisteredSibling.class.getName() + ";"));
    assertFalse(codec.isClassAllowed(TestControlPlanePrimitives.class.getName()));
    assertFalse(codec.isClassAllowed("[L" + TestControlPlanePrimitives.class.getName() + ";"));

    // Unregistered primitive arrays, gadgets, and malformed array descriptors are rejected.
    assertFalse(codec.isClassAllowed("[I"));
    assertFalse(codec.isClassAllowed("[V"));
    assertFalse(codec.isClassAllowed("[Lbyte;"));
    assertFalse(codec.isClassAllowed("[[Lbyte;"));
    assertFalse(codec.isClassAllowed("["));
    assertFalse(codec.isClassAllowed("[L;"));
    assertFalse(codec.isClassAllowed("[L" + DummyInput.class.getName()));
    assertFalse(codec.isClassAllowed("[L" + DummyInput.class.getName() + ";extra;"));
    assertFalse(codec.isClassAllowed("org.apache.commons.collections.functors.InvokerTransformer"));
    assertFalse(codec.isClassAllowed(null));
    assertFalse(codec.isClassAllowed(""));

    assertThrows(
        NullPointerException.class,
        () ->
            TaskRecoveryCodec.builder(
                    DummyDescriptor.class, DummyInput.class, DummyOutput.class, DummySummary.class)
                .allowDeserializationClass(null));

    TaskRecoveryCodecProvider provider =
        new TaskRecoveryCodecProvider() {
          @Override
          public Set<TableFormat> supportedFormats() {
            return Collections.singleton(TableFormat.PAIMON);
          }

          @Override
          public Map<String, TaskRecoveryCodec> codecsByExecutorFactory() {
            return Collections.singletonMap("dummy.Factory", codec);
          }
        };
    assertFalse(provider.legacyDefaultExecutorFactory(TableFormat.PAIMON).isPresent());
    assertFalse(provider.allowsLegacyMissingFactory(TableFormat.PAIMON));

    Set<Class<?>> jdkValues = TaskRecoveryCodec.standardJdkValueClasses();
    assertTrue(jdkValues.contains(String.class));
    assertTrue(jdkValues.contains(int.class));
    assertTrue(jdkValues.contains(HashMap.class));
    assertTrue(jdkValues.contains(ConcurrentHashMap.class));
    assertTrue(jdkValues.contains(BigDecimal.class));
    assertTrue(jdkValues.contains(UUID.class));
    assertTrue(jdkValues.contains(AtomicLong.class));
    assertFalse(jdkValues.contains(PriorityQueue.class));
    assertFalse(jdkValues.contains(Runtime.class));
    assertThrows(UnsupportedOperationException.class, () -> jdkValues.add(Object.class));

    TaskRecoveryCodec jdkCodec =
        TaskRecoveryCodec.builder(
                DummyDescriptor.class, DummyInput.class, DummyOutput.class, DummySummary.class)
            .allowDeserializationClasses(jdkValues)
            .build();
    assertTrue(jdkCodec.isClassAllowed(HashMap.class.getName()));
    assertFalse(jdkCodec.isClassAllowed(PriorityQueue.class.getName()));
  }

  @Test
  public void testMaintainerContextAndFormatLifecyclePluginDefaults() {
    Set<Long> customPins = Collections.singleton(42L);
    TableMaintainerContext ctx =
        new TableMaintainerContext() {
          @Override
          public TableConfiguration getTableConfiguration() {
            return null;
          }

          @Override
          public MaintainerMetrics getMetrics() {
            return null;
          }

          @Override
          public OptimizingInfo getOptimizingInfo() {
            return null;
          }

          @Override
          public Set<String> getHiveLocationPaths() {
            return Collections.emptySet();
          }
        };
    assertTrue(ctx.getPinnedVersionIds().isEmpty());
    assertTrue(ctx.getPinnedVersionIds(TableVersionStamp.CHANGE_DOMAIN).isEmpty());

    TableMaintainerContext delegatingCtx =
        new TableMaintainerContext() {
          @Override
          public TableConfiguration getTableConfiguration() {
            return null;
          }

          @Override
          public MaintainerMetrics getMetrics() {
            return null;
          }

          @Override
          public OptimizingInfo getOptimizingInfo() {
            return null;
          }

          @Override
          public Set<String> getHiveLocationPaths() {
            return Collections.emptySet();
          }

          @Override
          public Set<Long> getPinnedVersionIds() {
            return new HashSet<>(customPins);
          }
        };
    assertEquals(customPins, delegatingCtx.getPinnedVersionIds(TableVersionStamp.BASE_DOMAIN));
    assertEquals(customPins, delegatingCtx.getPinnedVersionIds(TableVersionStamp.CHANGE_DOMAIN));

    FormatLifecyclePlugin plugin =
        new FormatLifecyclePlugin() {
          @Override
          public String name() {
            return "dummy";
          }

          @Override
          public void open(Map<String, String> properties) {}

          @Override
          public void close() {}

          @Override
          public Set<TableFormat> supportedFormats() {
            return Collections.emptySet();
          }

          @Override
          public Set<TableActionClass> supportedActionClasses(TableFormat format) {
            return Collections.emptySet();
          }

          @Override
          public TableActionEvaluation evaluate(ActionEvalContext context) {
            return null;
          }

          @Override
          public TableActionPlan plan(ActionPlanContext context) {
            return null;
          }

          @Override
          public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
            return Optional.empty();
          }
        };
    assertFalse(plugin.supportsRecoveryCommitReplay());
    assertFalse(plugin.supportsReplanOnRecovery(OptimizingType.FULL));
    assertFalse(plugin.supportsReadOnlyFullReconciliation());
    plugin.initializeServerRuntime(new Configurations());
  }
}
