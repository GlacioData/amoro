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

package org.apache.amoro.server.process.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.formats.iceberg.controlplane.IcebergFormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.PluginConfiguration;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.utils.JacksonUtil;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;

/**
 * Verifies {@code lifecycle-plugins.yaml} defaults and SPI discovery for {@link
 * FormatLifecyclePlugin} implementations on the AMS classpath.
 */
public class TestPaimonPluginLoading {

  @Test
  public void yamlInstallsIcebergAndPaimonLifecyclePlugins() throws Exception {
    List<PluginConfiguration> configs = loadLifecyclePluginConfigurationsForTest();
    PluginConfiguration iceberg =
        findPluginConfig(configs, IcebergFormatLifecyclePlugin.PLUGIN_NAME);
    PluginConfiguration paimon = findPluginConfig(configs, PaimonFormatLifecyclePlugin.PLUGIN_NAME);

    assertTrue(iceberg.isEnabled(), "iceberg lifecycle plugin must be enabled in default YAML");
    assertTrue(paimon.isEnabled(), "paimon lifecycle plugin must be enabled in default YAML");
    assertEquals(
        "true",
        paimon.getProperties().get("optimizing.enabled"),
        "default config must configure Paimon optimizing.enabled");
    assertEquals(
        "true",
        paimon.getProperties().get("sync-table-meta.enabled"),
        "default config must configure Paimon sync-table-meta.enabled");
  }

  @Test
  public void distinctPluginNames() {
    List<FormatLifecyclePlugin> plugins = loadLifecyclePlugins();
    Set<String> nameSet =
        plugins.stream().map(FormatLifecyclePlugin::name).collect(Collectors.toSet());

    assertEquals(
        plugins.size(),
        nameSet.size(),
        "FormatLifecyclePlugin implementations must have distinct plugin names; found duplicates: "
            + findDuplicateNames(plugins));
  }

  @Test
  public void lifecyclePluginsRegisteredUnderExpectedNames() {
    Set<String> names =
        loadLifecyclePlugins().stream()
            .map(FormatLifecyclePlugin::name)
            .collect(Collectors.toSet());

    assertTrue(
        names.contains(IcebergFormatLifecyclePlugin.PLUGIN_NAME),
        "Expected Iceberg plugin 'iceberg', but discovered names are: " + names);
    assertTrue(
        names.contains(PaimonFormatLifecyclePlugin.PLUGIN_NAME),
        "Expected Paimon plugin 'paimon', but discovered names are: " + names);
  }

  private static PluginConfiguration findPluginConfig(
      List<PluginConfiguration> configs, String name) {
    return configs.stream()
        .filter(c -> name.equals(c.getName()))
        .findFirst()
        .orElseThrow(
            () ->
                new AssertionError(
                    FormatLifecyclePluginManager.CONFIG_FILE_NAME + " must contain name: " + name));
  }

  private static List<FormatLifecyclePlugin> loadLifecyclePlugins() {
    ServiceLoader<FormatLifecyclePlugin> loader = ServiceLoader.load(FormatLifecyclePlugin.class);
    return StreamSupport.stream(loader.spliterator(), false).collect(Collectors.toList());
  }

  @SuppressWarnings("unchecked")
  private static List<PluginConfiguration> loadLifecyclePluginConfigurationsForTest()
      throws Exception {
    Path yamlPath =
        findProjectRoot()
            .resolve(
                "dist/src/main/amoro-bin/conf/plugins/"
                    + FormatLifecyclePluginManager.CONFIG_FILE_NAME);
    Map<String, Object> yamlObj;
    try (InputStream input = Files.newInputStream(yamlPath)) {
      yamlObj = new Yaml().loadAs(input, Map.class);
    }
    JsonNode pluginList =
        JacksonUtil.fromObjects(yamlObj).get(FormatLifecyclePluginManager.TOP_LEVEL_KEY);

    List<PluginConfiguration> configs = new ArrayList<>();
    for (int i = 0; i < pluginList.size(); i++) {
      configs.add(PluginConfiguration.fromJSONObject(pluginList.get(i)));
    }
    return configs;
  }

  private static Path findProjectRoot() {
    Path current = Paths.get("").toAbsolutePath();
    while (current != null && !Files.exists(current.resolve("dist/src/main/amoro-bin"))) {
      current = current.getParent();
    }
    if (current == null) {
      throw new IllegalStateException("Cannot locate Amoro project root");
    }
    return current;
  }

  private static Map<String, List<String>> findDuplicateNames(List<FormatLifecyclePlugin> plugins) {
    Map<String, List<String>> byName = new HashMap<>();
    for (FormatLifecyclePlugin plugin : plugins) {
      byName
          .computeIfAbsent(plugin.name(), key -> new ArrayList<>())
          .add(plugin.getClass().getName());
    }
    Map<String, List<String>> duplicates = new HashMap<>();
    for (Map.Entry<String, List<String>> entry : byName.entrySet()) {
      if (new HashSet<>(entry.getValue()).size() > 1) {
        duplicates.put(entry.getKey(), entry.getValue());
      }
    }
    return duplicates;
  }
}
