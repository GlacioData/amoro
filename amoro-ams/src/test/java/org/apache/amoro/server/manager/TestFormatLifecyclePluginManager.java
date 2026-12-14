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

package org.apache.amoro.server.manager;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.TableFormat;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.formats.lance.LanceFormatLifecyclePlugin;
import org.apache.amoro.formats.lance.LanceTable;
import org.apache.amoro.maintainer.TableMaintainerProvider;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.server.controlplane.UnifiedLifecycleTestFixtures;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager.PluginConfigurationException;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Unit tests for {@link FormatLifecyclePluginManager} covering transactional 7-step startup,
 * pre-validation atomicity, rollback/HA lifecycle, strict YAML schema & deprecation rules, and
 * {@link TableMaintainerProvider} SPI instantiation.
 */
class TestFormatLifecyclePluginManager {

  private static final TableFormat CUSTOM_FORMAT_A = TableFormat.register("TEST_FORMAT_A");
  private static final TableFormat CUSTOM_FORMAT_B = TableFormat.register("TEST_FORMAT_B");
  private static final TableFormat CUSTOM_FORMAT_C = TableFormat.register("TEST_FORMAT_C");

  @TempDir Path tempDir;

  @Test
  void stagedStartupPublishesImmutableRegistryWithSharedInstanceIdentity() throws IOException {
    Path yaml = tempDir.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    writeYaml(
        yaml,
        "lifecycle-plugins:\n"
            + "  - name: plugin-b\n"
            + "    enabled: true\n"
            + "    priority: 200\n"
            + "    properties:\n"
            + "      mode: strict\n"
            + "  - name: plugin-a\n"
            + "    enabled: true\n"
            + "    priority: 50\n"
            + "    properties:\n"
            + "      optimizing.enabled: true\n");

    List<String> timeline = new ArrayList<>();
    RecordingPlugin pluginA = new RecordingPlugin("plugin-a", CUSTOM_FORMAT_A, timeline);
    RecordingPlugin pluginB = new RecordingPlugin("plugin-b", CUSTOM_FORMAT_B, timeline);
    Configurations serverConfig = new Configurations();
    serverConfig.setString("test.key", "test-value");
    ExecuteEngine engine = org.mockito.Mockito.mock(ExecuteEngine.class);

    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(yaml, Arrays.asList(pluginB, pluginA))) {
      assertFalse(manager.isInitialized());
      manager.initialize(serverConfig, Collections.singletonList(engine));
      assertTrue(manager.isInitialized());

      // Step order: validate all -> open in priority order -> initRuntime -> availableEngines
      assertEquals(
          Arrays.asList(
              "plugin-b:validate",
              "plugin-a:validate",
              "plugin-a:open",
              "plugin-b:open",
              "plugin-a:initRuntime",
              "plugin-b:initRuntime",
              "plugin-a:engines",
              "plugin-b:engines"),
          timeline);

      // Single shared plugin instance identity across all accessors
      assertSame(pluginA, manager.listEnabledPlugins().get(0));
      assertSame(pluginB, manager.listEnabledPlugins().get(1));
      assertSame(pluginA, manager.getPlugin("plugin-a"));
      assertSame(pluginB, manager.getPlugin("plugin-b"));
      assertSame(pluginA, manager.getPluginForFormat(CUSTOM_FORMAT_A));
      assertSame(pluginB, manager.getPluginForFormat(CUSTOM_FORMAT_B));
      assertSame(serverConfig, pluginA.lastServerConfig);
      assertSame(serverConfig, pluginB.lastServerConfig);
      assertEquals(Collections.singletonList(engine), pluginA.lastEngines);
      assertEquals(Collections.singletonList(engine), pluginB.lastEngines);
      assertEquals("true", pluginA.openedProperties.get("optimizing.enabled"));
      assertEquals("strict", pluginB.openedProperties.get("mode"));

      // Published views are strictly immutable
      assertThrows(UnsupportedOperationException.class, () -> manager.listEnabledPlugins().clear());
      assertThrows(
          UnsupportedOperationException.class,
          () -> manager.pluginsByFormat().put(CUSTOM_FORMAT_C, pluginA));
      assertThrows(
          UnsupportedOperationException.class, () -> manager.pluginsByName().put("other", pluginA));
      assertThrows(
          UnsupportedOperationException.class,
          () -> manager.getAllDiscoveredPluginNames().add("other"));

      // Double initialization must fail without re-opening plugins
      assertThrows(IllegalStateException.class, manager::initialize);
      assertEquals(1, pluginA.openCount.get());
      assertEquals(1, pluginB.openCount.get());
    }
  }

  @Test
  void preValidationAtomicityRejectsInvalidSecondPluginBeforeAnyOpen() throws IOException {
    Path yaml = tempDir.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    writeYaml(
        yaml,
        "lifecycle-plugins:\n"
            + "  - name: plugin-1\n"
            + "    enabled: true\n"
            + "    priority: 10\n"
            + "    properties:\n"
            + "      valid: true\n"
            + "  - name: plugin-2\n"
            + "    enabled: true\n"
            + "    priority: 20\n"
            + "    properties:\n"
            + "      unknown-key: bad\n");

    List<String> timeline = new ArrayList<>();
    RecordingPlugin plugin1 = new RecordingPlugin("plugin-1", CUSTOM_FORMAT_A, timeline);
    RecordingPlugin plugin2 = new RecordingPlugin("plugin-2", CUSTOM_FORMAT_B, timeline);
    plugin2.rejectUnknownKey = "unknown-key";

    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(yaml, Arrays.asList(plugin1, plugin2))) {
      IllegalArgumentException thrown =
          assertThrows(IllegalArgumentException.class, manager::initialize);
      assertTrue(thrown.getMessage().contains("unknown-key"));
      assertFalse(manager.isInitialized());
      assertEquals(0, plugin1.openCount.get());
      assertEquals(0, plugin1.initRuntimeCount.get());
      assertEquals(0, plugin1.enginesCount.get());
      assertEquals(0, plugin1.closeCount.get());
      assertEquals(1, plugin1.validateCount.get());
      assertEquals(1, plugin2.validateCount.get());
      assertEquals(0, plugin2.openCount.get());
    }

    // Even if plugin-2 is disabled, invalid properties still fail fast before plugin-1 opens
    Path disabledInvalidYaml = tempDir.resolve("disabled-invalid.yaml");
    writeYaml(
        disabledInvalidYaml,
        "lifecycle-plugins:\n"
            + "  - name: plugin-1\n"
            + "    enabled: true\n"
            + "    priority: 10\n"
            + "  - name: plugin-2\n"
            + "    enabled: false\n"
            + "    priority: 20\n"
            + "    properties:\n"
            + "      unknown-key: bad\n");
    RecordingPlugin fresh1 = new RecordingPlugin("plugin-1", CUSTOM_FORMAT_A, new ArrayList<>());
    RecordingPlugin fresh2 = new RecordingPlugin("plugin-2", CUSTOM_FORMAT_B, new ArrayList<>());
    fresh2.rejectUnknownKey = "unknown-key";
    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(disabledInvalidYaml, Arrays.asList(fresh1, fresh2))) {
      assertThrows(IllegalArgumentException.class, manager::initialize);
      assertEquals(0, fresh1.openCount.get());
      assertEquals(0, fresh2.openCount.get());
    }
  }

  @Test
  void distDefaultYamlLeavesLanceDisabledWhileTestYamlEnablesAllThreeFormats() throws IOException {
    Path distYaml = resolveDistLifecyclePluginsYaml();
    try (FormatLifecyclePluginManager distManager = new FormatLifecyclePluginManager(distYaml)) {
      distManager.initialize();
      assertTrue(distManager.isInitialized());
      assertTrue(distManager.isPluginEnabled("iceberg"));
      assertTrue(distManager.isPluginEnabled("paimon"));
      assertFalse(distManager.isPluginEnabled(LanceFormatLifecyclePlugin.PLUGIN_NAME));
      assertFalse(distManager.isFormatEnabled(LanceTable.LANCE_FORMAT));
      assertNull(distManager.getPluginForFormat(LanceTable.LANCE_FORMAT));
      assertTrue(distManager.isFormatEnabled(TableFormat.ICEBERG));
      assertTrue(distManager.isFormatEnabled(TableFormat.MIXED_ICEBERG));
      assertTrue(distManager.isFormatEnabled(TableFormat.MIXED_HIVE));
      assertTrue(distManager.isFormatEnabled(TableFormat.PAIMON));
      assertTrue(
          distManager
              .getAllDiscoveredPluginNames()
              .contains(LanceFormatLifecyclePlugin.PLUGIN_NAME));
    }

    Path testYaml = UnifiedLifecycleTestFixtures.copyTestLifecyclePluginsYaml(tempDir);
    try (FormatLifecyclePluginManager testManager = new FormatLifecyclePluginManager(testYaml)) {
      testManager.initialize();
      assertTrue(testManager.isInitialized());
      assertTrue(testManager.isPluginEnabled("iceberg"));
      assertTrue(testManager.isPluginEnabled("paimon"));
      assertTrue(testManager.isPluginEnabled(LanceFormatLifecyclePlugin.PLUGIN_NAME));
      assertTrue(testManager.isFormatEnabled(LanceTable.LANCE_FORMAT));
      assertTrue(testManager.isOptimizingEnabled(LanceTable.LANCE_FORMAT));
      FormatLifecyclePlugin lance = testManager.getPluginForFormat(LanceTable.LANCE_FORMAT);
      assertNotNull(lance);
      assertTrue(lance instanceof LanceFormatLifecyclePlugin);
      assertSame(lance, testManager.getPlugin(LanceFormatLifecyclePlugin.PLUGIN_NAME));
      assertEquals(
          EnumSet.of(
              TableActionClass.REWRITE_DATA,
              TableActionClass.BUILD_INDEX,
              TableActionClass.EXPIRE_VERSIONS,
              TableActionClass.RECLAIM_STORAGE),
          lance.supportedActionClasses(LanceTable.LANCE_FORMAT));
    }
  }

  @Test
  void disabledPluginTriggersZeroSideEffectsAndIsExcludedFromRegistry() throws IOException {
    Path yaml = tempDir.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    writeYaml(
        yaml,
        "lifecycle-plugins:\n"
            + "  - name: active-plugin\n"
            + "    enabled: true\n"
            + "    priority: 10\n"
            + "  - name: disabled-plugin\n"
            + "    enabled: false\n"
            + "    priority: 20\n");

    List<String> timeline = new ArrayList<>();
    RecordingPlugin active = new RecordingPlugin("active-plugin", CUSTOM_FORMAT_A, timeline);
    RecordingPlugin disabled = new RecordingPlugin("disabled-plugin", CUSTOM_FORMAT_B, timeline);
    RecordingPlugin unconfigured =
        new RecordingPlugin("unconfigured-plugin", CUSTOM_FORMAT_C, timeline);

    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(yaml, Arrays.asList(active, disabled, unconfigured))) {
      manager.initialize();

      assertEquals(1, active.openCount.get());
      assertEquals(1, active.initRuntimeCount.get());
      assertEquals(1, active.enginesCount.get());

      assertEquals(0, disabled.openCount.get());
      assertEquals(0, disabled.initRuntimeCount.get());
      assertEquals(0, disabled.enginesCount.get());
      assertEquals(0, disabled.closeCount.get());

      assertEquals(0, unconfigured.validateCount.get());
      assertEquals(0, unconfigured.openCount.get());
      assertEquals(0, unconfigured.initRuntimeCount.get());
      assertEquals(0, unconfigured.enginesCount.get());

      assertEquals(Collections.singletonList(active), manager.listEnabledPlugins());
      assertTrue(manager.isPluginEnabled("active-plugin"));
      assertFalse(manager.isPluginEnabled("disabled-plugin"));
      assertFalse(manager.isFormatEnabled(CUSTOM_FORMAT_B));
      assertNull(manager.getPlugin("disabled-plugin"));
      assertNull(manager.getPluginForFormat(CUSTOM_FORMAT_B));
      assertFalse(manager.getPluginConfiguration("disabled-plugin").get().isEnabled());
      assertEquals(
          new LinkedHashSet<>(
              Arrays.asList("active-plugin", "disabled-plugin", "unconfigured-plugin")),
          manager.getAllDiscoveredPluginNames());
    }
    assertEquals(1, active.closeCount.get());
    assertEquals(0, disabled.closeCount.get());
  }

  @Test
  void midInitFailuresRollBackAlreadyOpenedPluginsInReverseOrder() throws IOException {
    Path yaml = tempDir.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    writeYaml(
        yaml,
        "lifecycle-plugins:\n"
            + "  - name: p1\n"
            + "    enabled: true\n"
            + "    priority: 10\n"
            + "  - name: p2\n"
            + "    enabled: true\n"
            + "    priority: 20\n"
            + "  - name: p3\n"
            + "    enabled: true\n"
            + "    priority: 30\n");

    // Case 1: p3 fails in open() -> p3 closes itself, then p2, p1 close in reverse order
    List<String> openFailTimeline = new ArrayList<>();
    RecordingPlugin p1 = new RecordingPlugin("p1", CUSTOM_FORMAT_A, openFailTimeline);
    RecordingPlugin p2 = new RecordingPlugin("p2", CUSTOM_FORMAT_B, openFailTimeline);
    RecordingPlugin p3 = new RecordingPlugin("p3", CUSTOM_FORMAT_C, openFailTimeline);
    p3.throwOnOpen = new IllegalStateException("open boom");

    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(yaml, Arrays.asList(p1, p2, p3))) {
      IllegalStateException thrown = assertThrows(IllegalStateException.class, manager::initialize);
      assertEquals("open boom", thrown.getMessage());
      assertFalse(manager.isInitialized());
      assertTrue(manager.listEnabledPlugins().isEmpty());
      assertTrue(manager.pluginsByFormat().isEmpty());
      assertEquals(
          Arrays.asList("p3:close", "p2:close", "p1:close"), closeEvents(openFailTimeline));
    }

    // Case 2: p2 fails in initializeServerRuntime() -> p3, p2, p1 close in reverse order
    List<String> runtimeFailTimeline = new ArrayList<>();
    RecordingPlugin r1 = new RecordingPlugin("p1", CUSTOM_FORMAT_A, runtimeFailTimeline);
    RecordingPlugin r2 = new RecordingPlugin("p2", CUSTOM_FORMAT_B, runtimeFailTimeline);
    RecordingPlugin r3 = new RecordingPlugin("p3", CUSTOM_FORMAT_C, runtimeFailTimeline);
    r2.throwOnInitRuntime = new IllegalStateException("runtime boom");

    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(yaml, Arrays.asList(r1, r2, r3))) {
      IllegalStateException thrown = assertThrows(IllegalStateException.class, manager::initialize);
      assertEquals("runtime boom", thrown.getMessage());
      assertFalse(manager.isInitialized());
      assertEquals(
          Arrays.asList("p3:close", "p2:close", "p1:close"), closeEvents(runtimeFailTimeline));
    }
  }

  @Test
  void haReElectionClosesInReverseOrderAndReInitializesWithoutStaleState() throws IOException {
    Path yaml = tempDir.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    writeYaml(
        yaml,
        "lifecycle-plugins:\n"
            + "  - name: alpha\n"
            + "    enabled: true\n"
            + "    priority: 10\n"
            + "  - name: beta\n"
            + "    enabled: true\n"
            + "    priority: 20\n");

    List<String> timeline = new ArrayList<>();
    RecordingPlugin alpha = new RecordingPlugin("alpha", CUSTOM_FORMAT_A, timeline);
    RecordingPlugin beta = new RecordingPlugin("beta", CUSTOM_FORMAT_B, timeline);

    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(yaml, Arrays.asList(alpha, beta))) {
      manager.initialize(new Configurations(), Collections.emptyList());
      assertTrue(manager.isInitialized());
      assertEquals(2, manager.listEnabledPlugins().size());

      // Leader step-down: reverse close and full snapshot reset
      manager.close();
      assertFalse(manager.isInitialized());
      assertTrue(manager.listEnabledPlugins().isEmpty());
      assertTrue(manager.pluginsByFormat().isEmpty());
      assertNull(manager.getPlugin("alpha"));
      assertNull(manager.getPluginForFormat(CUSTOM_FORMAT_A));
      assertEquals(Arrays.asList("beta:close", "alpha:close"), closeEvents(timeline));

      // Leader re-election: re-initialize cleanly on same manager instance
      timeline.clear();
      manager.initialize(new Configurations(), Collections.emptyList());
      assertTrue(manager.isInitialized());
      assertEquals(2, alpha.openCount.get());
      assertEquals(2, beta.openCount.get());
      assertEquals(2, alpha.initRuntimeCount.get());
      assertEquals(2, beta.initRuntimeCount.get());
      assertEquals(2, alpha.enginesCount.get());
      assertEquals(2, beta.enginesCount.get());
      assertSame(alpha, manager.getPluginForFormat(CUSTOM_FORMAT_A));
      assertSame(beta, manager.getPluginForFormat(CUSTOM_FORMAT_B));
    }
    assertEquals(2, alpha.closeCount.get());
    assertEquals(2, beta.closeCount.get());
  }

  @Test
  void strictYamlSchemaAndFormatConflictFailFast() throws IOException {
    RecordingPlugin plugin1 = new RecordingPlugin("p1", CUSTOM_FORMAT_A, new ArrayList<>());
    RecordingPlugin plugin2 = new RecordingPlugin("p2", CUSTOM_FORMAT_A, new ArrayList<>());

    // 1. Unknown top-level key
    assertYamlFailsFast(
        "unknown-top-level:\n  - name: p1\n", Arrays.asList(plugin1), "top-level key");

    // 2. Empty lifecycle-plugins list
    assertYamlFailsFast("lifecycle-plugins: []\n", Arrays.asList(plugin1), "at least one plugin");

    // 3. Unknown field inside entry
    assertYamlFailsFast(
        "lifecycle-plugins:\n  - name: p1\n    extraField: 123\n",
        Arrays.asList(plugin1),
        "Unknown field");

    // 4. Non-boolean enabled scalar
    assertYamlFailsFast(
        "lifecycle-plugins:\n  - name: p1\n    enabled: yes\n",
        Arrays.asList(plugin1),
        "non-boolean");

    // 5. Unknown plugin name
    assertYamlFailsFast(
        "lifecycle-plugins:\n  - name: does-not-exist\n    enabled: true\n",
        Arrays.asList(plugin1),
        "Unknown lifecycle plugin");

    // 6. Duplicate plugin name
    assertYamlFailsFast(
        "lifecycle-plugins:\n  - name: p1\n    enabled: true\n  - name: p1\n    enabled: false\n",
        Arrays.asList(plugin1),
        "Duplicate lifecycle plugin");

    // 7. Overlapping TableFormat ownership across two enabled plugins -> fails fast before open()
    assertYamlFailsFast(
        "lifecycle-plugins:\n  - name: p1\n    enabled: true\n  - name: p2\n    enabled: true\n",
        Arrays.asList(plugin1, plugin2),
        "Conflicting TableFormat ownership");
    assertEquals(0, plugin1.openCount.get());
    assertEquals(0, plugin2.openCount.get());
  }

  @Test
  void legacyProcessFactoriesYamlDeprecationAndFailFastRules() throws IOException {
    // Case A: Both lifecycle-plugins.yaml and legacy process-factories.yaml exist -> loads new &
    // emits deprecation WARN
    Path coexistingDir = tempDir.resolve("coexisting");
    Files.createDirectories(coexistingDir);
    Path newYaml = coexistingDir.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    Path legacyYaml = coexistingDir.resolve(FormatLifecyclePluginManager.LEGACY_CONFIG_FILE_NAME);
    writeYaml(
        newYaml,
        "lifecycle-plugins:\n" + "  - name: p1\n" + "    enabled: true\n" + "    priority: 1\n");
    writeYaml(legacyYaml, "process-factories: []\n");

    RecordingPlugin p1 = new RecordingPlugin("p1", CUSTOM_FORMAT_A, new ArrayList<>());
    List<String> warnings = new CopyOnWriteArrayList<>();
    try (LogCapture ignored = LogCapture.attachWarn(FormatLifecyclePluginManager.class, warnings);
        FormatLifecyclePluginManager manager =
            new FormatLifecyclePluginManager(newYaml, Collections.singletonList(p1))) {
      manager.initialize();
      assertTrue(manager.isInitialized());
      assertTrue(manager.isPluginEnabled("p1"));
      assertTrue(
          warnings.stream()
              .anyMatch(
                  msg ->
                      msg.contains("Deprecated plugin configuration")
                          && msg.contains(FormatLifecyclePluginManager.LEGACY_CONFIG_FILE_NAME)
                          && msg.contains(FormatLifecyclePluginManager.CONFIG_FILE_NAME)),
          "Expected deprecation WARN log, got: " + warnings);
    }

    // Case B: Only process-factories.yaml exists (missing lifecycle-plugins.yaml) -> fail fast
    Path legacyOnlyDir = tempDir.resolve("legacy-only");
    Files.createDirectories(legacyOnlyDir);
    Path missingNewYaml = legacyOnlyDir.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    writeYaml(
        legacyOnlyDir.resolve(FormatLifecyclePluginManager.LEGACY_CONFIG_FILE_NAME),
        "process-factories: []\n");
    RecordingPlugin p2 = new RecordingPlugin("p1", CUSTOM_FORMAT_A, new ArrayList<>());
    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(missingNewYaml, Collections.singletonList(p2))) {
      PluginConfigurationException thrown =
          assertThrows(PluginConfigurationException.class, manager::initialize);
      assertTrue(
          thrown.getMessage().contains(FormatLifecyclePluginManager.LEGACY_CONFIG_FILE_NAME));
      assertTrue(thrown.getMessage().contains(FormatLifecyclePluginManager.CONFIG_FILE_NAME));
      assertFalse(manager.isInitialized());
      assertEquals(0, p2.openCount.get());
    }

    // Case C: Missing both files -> fail fast
    Path emptyDir = tempDir.resolve("empty");
    Files.createDirectories(emptyDir);
    try (FormatLifecyclePluginManager manager =
        new FormatLifecyclePluginManager(
            emptyDir.resolve(FormatLifecyclePluginManager.CONFIG_FILE_NAME),
            Collections.singletonList(p2))) {
      assertThrows(PluginConfigurationException.class, manager::initialize);
    }
  }

  @Test
  void serviceLoaderInstantiatesAllTableMaintainerProvidersWithoutError() {
    ServiceLoader<TableMaintainerProvider> loader =
        ServiceLoader.load(TableMaintainerProvider.class);
    List<TableMaintainerProvider> providers = new ArrayList<>();
    Set<TableFormat> coveredFormats = new LinkedHashSet<>();
    for (TableMaintainerProvider provider : loader) {
      assertNotNull(provider);
      Set<TableFormat> supported = provider.supportedFormats();
      assertNotNull(supported);
      assertFalse(supported.isEmpty(), "Provider " + provider.getClass().getName() + " empty");
      providers.add(provider);
      coveredFormats.addAll(supported);
    }
    assertFalse(providers.isEmpty(), "Expected at least one TableMaintainerProvider on classpath");
    assertTrue(
        coveredFormats.containsAll(
            Arrays.asList(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE)),
        "Covered formats missing expected SPI coverage: " + coveredFormats);
  }

  private void assertYamlFailsFast(
      String yamlContent, List<FormatLifecyclePlugin> plugins, String expectedMessageSnippet)
      throws IOException {
    Path yaml = Files.createTempFile(tempDir, "invalid-", ".yaml");
    writeYaml(yaml, yamlContent);
    try (FormatLifecyclePluginManager manager = new FormatLifecyclePluginManager(yaml, plugins)) {
      PluginConfigurationException thrown =
          assertThrows(PluginConfigurationException.class, manager::initialize);
      assertTrue(
          thrown.getMessage().contains(expectedMessageSnippet),
          "Expected '" + expectedMessageSnippet + "' in: " + thrown.getMessage());
      assertFalse(manager.isInitialized());
      assertTrue(manager.listEnabledPlugins().isEmpty());
    }
  }

  private static List<String> closeEvents(List<String> timeline) {
    List<String> closes = new ArrayList<>();
    for (String event : timeline) {
      if (event.endsWith(":close")) {
        closes.add(event);
      }
    }
    return closes;
  }

  private static Path resolveDistLifecyclePluginsYaml() {
    Path candidate = Paths.get("dist/src/main/amoro-bin/conf/plugins/lifecycle-plugins.yaml");
    if (Files.isRegularFile(candidate)) {
      return candidate;
    }
    Path parentCandidate =
        Paths.get("..").resolve("dist/src/main/amoro-bin/conf/plugins/lifecycle-plugins.yaml");
    if (Files.isRegularFile(parentCandidate)) {
      return parentCandidate.normalize();
    }
    throw new IllegalStateException(
        "Unable to locate dist/src/main/amoro-bin/conf/plugins/lifecycle-plugins.yaml from "
            + Paths.get("").toAbsolutePath());
  }

  private static void writeYaml(Path target, String content) throws IOException {
    Files.write(target, content.getBytes(StandardCharsets.UTF_8));
  }

  private static final class RecordingPlugin implements FormatLifecyclePlugin {
    private final String pluginName;
    private final TableFormat format;
    private final List<String> timeline;

    private final AtomicInteger validateCount = new AtomicInteger();
    private final AtomicInteger openCount = new AtomicInteger();
    private final AtomicInteger initRuntimeCount = new AtomicInteger();
    private final AtomicInteger enginesCount = new AtomicInteger();
    private final AtomicInteger closeCount = new AtomicInteger();

    private volatile Map<String, String> openedProperties = Collections.emptyMap();
    private volatile Configurations lastServerConfig;
    private volatile List<ExecuteEngine> lastEngines = Collections.emptyList();
    private volatile String rejectUnknownKey;
    private volatile RuntimeException throwOnOpen;
    private volatile RuntimeException throwOnInitRuntime;

    private RecordingPlugin(String pluginName, TableFormat format, List<String> timeline) {
      this.pluginName = pluginName;
      this.format = format;
      this.timeline = timeline;
    }

    @Override
    public String name() {
      return pluginName;
    }

    @Override
    public void validateProperties(Map<String, String> properties) {
      validateCount.incrementAndGet();
      timeline.add(pluginName + ":validate");
      if (rejectUnknownKey != null
          && properties != null
          && properties.containsKey(rejectUnknownKey)) {
        throw new IllegalArgumentException(
            "Unknown property '" + rejectUnknownKey + "' for plugin " + pluginName);
      }
    }

    @Override
    public void open(Map<String, String> properties) {
      openCount.incrementAndGet();
      timeline.add(pluginName + ":open");
      if (throwOnOpen != null) {
        throw throwOnOpen;
      }
      this.openedProperties = properties == null ? Collections.emptyMap() : properties;
    }

    @Override
    public void initializeServerRuntime(Configurations serviceConfig) {
      initRuntimeCount.incrementAndGet();
      timeline.add(pluginName + ":initRuntime");
      if (throwOnInitRuntime != null) {
        throw throwOnInitRuntime;
      }
      this.lastServerConfig = serviceConfig;
    }

    @Override
    public void availableExecuteEngines(Collection<ExecuteEngine> engines) {
      enginesCount.incrementAndGet();
      timeline.add(pluginName + ":engines");
      this.lastEngines = engines == null ? Collections.emptyList() : new ArrayList<>(engines);
    }

    @Override
    public void close() {
      closeCount.incrementAndGet();
      timeline.add(pluginName + ":close");
    }

    @Override
    public Set<TableFormat> supportedFormats() {
      return Collections.singleton(format);
    }

    @Override
    public Set<TableActionClass> supportedActionClasses(TableFormat tableFormat) {
      return format.equals(tableFormat)
          ? Collections.singleton(TableActionClass.REWRITE_DATA)
          : Collections.emptySet();
    }

    @Override
    public TableActionEvaluation evaluate(ActionEvalContext context) {
      return TableActionEvaluation.notNecessary(TableVersionStamp.empty());
    }

    @Override
    public TableActionPlan plan(ActionPlanContext context) {
      return TableActionPlan.empty(
          context.getDescriptor(),
          org.apache.amoro.controlplane.spi.ExecutionMode.OPTIMIZER_TASKS,
          context.getExpectedPinnedVersion(),
          context.getProcessId());
    }

    @Override
    public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
      return Optional.empty();
    }
  }

  private static final class LogCapture extends AbstractAppender implements AutoCloseable {
    private final LoggerConfig loggerConfig;
    private final LoggerContext context;
    private final List<String> messages;

    private LogCapture(
        String name, LoggerContext context, LoggerConfig loggerConfig, List<String> messages) {
      super(name, null, null, false, null);
      this.context = context;
      this.loggerConfig = loggerConfig;
      this.messages = messages;
    }

    static LogCapture attachWarn(Class<?> target, List<String> messages) {
      LoggerContext context = (LoggerContext) LogManager.getContext(false);
      Configuration config = context.getConfiguration();
      LoggerConfig loggerConfig = config.getLoggerConfig(target.getName());
      LogCapture appender =
          new LogCapture("test-warn-capture-" + System.nanoTime(), context, loggerConfig, messages);
      appender.start();
      loggerConfig.addAppender(appender, Level.WARN, null);
      context.updateLoggers();
      return appender;
    }

    @Override
    public void append(LogEvent event) {
      if (event.getLevel().isMoreSpecificThan(Level.WARN)) {
        messages.add(event.getMessage().getFormattedMessage());
      }
    }

    @Override
    public void close() {
      loggerConfig.removeAppender(getName());
      stop();
      context.updateLoggers();
    }
  }
}
