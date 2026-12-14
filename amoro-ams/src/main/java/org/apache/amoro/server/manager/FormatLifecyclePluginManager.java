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

import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.exception.LoadingPluginException;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.server.Environments;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.AbstractConstruct;
import org.yaml.snakeyaml.constructor.SafeConstructor;
import org.yaml.snakeyaml.error.YAMLException;
import org.yaml.snakeyaml.nodes.Node;
import org.yaml.snakeyaml.nodes.NodeId;
import org.yaml.snakeyaml.nodes.ScalarNode;
import org.yaml.snakeyaml.nodes.Tag;
import org.yaml.snakeyaml.representer.Representer;
import org.yaml.snakeyaml.resolver.Resolver;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Transactional lifecycle manager for {@link FormatLifecyclePlugin} SPI implementations configured
 * via {@code conf/plugins/lifecycle-plugins.yaml}.
 *
 * <p>Executes a strict 7-step atomic startup sequence:
 *
 * <ol>
 *   <li>Discover SPI and external {@link FormatLifecyclePlugin} implementations without triggering
 *       runtime side effects on disabled plugins;
 *   <li>Parse and strictly validate {@code lifecycle-plugins.yaml} (checking legacy {@code
 *       process-factories.yaml} deprecation rules, rejecting missing/misspelled top-level keys,
 *       duplicate/unknown plugin names, non-boolean {@code enabled}, invalid {@code priority}, and
 *       invoking {@link FormatLifecyclePlugin#validateProperties(Map)} on every configured entry
 *       before opening any plugin);
 *   <li>Validate {@link TableFormat} ownership uniqueness across all enabled plugins;
 *   <li>Open enabled plugins in ascending {@code priority} order (tie-broken by plugin name);
 *   <li>Invoke {@link FormatLifecyclePlugin#initializeServerRuntime(Configurations)} on enabled
 *       plugins;
 *   <li>Invoke {@link FormatLifecyclePlugin#availableExecuteEngines(Collection)} on enabled
 *       plugins;
 *   <li>Atomically publish an immutable plugin registry snapshot.
 * </ol>
 *
 * <p>On failure at any step, all already-opened plugins are closed in reverse installation order
 * and no partial registry is ever published. Symmetric {@link #close()} resets the registry cleanly
 * so HA leader re-election can re-run {@link #initialize(Configurations, Collection)} safely.
 */
public class FormatLifecyclePluginManager implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(FormatLifecyclePluginManager.class);

  public static final String PLUGIN_CATEGORY = "lifecycle-plugins";
  public static final String CONFIG_FILE_NAME = "lifecycle-plugins.yaml";
  public static final String LEGACY_CONFIG_FILE_NAME = "process-factories.yaml";
  public static final String TOP_LEVEL_KEY = "lifecycle-plugins";

  private static final String KEY_NAME = "name";
  private static final String KEY_ENABLED = "enabled";
  private static final String KEY_PRIORITY = "priority";
  private static final String KEY_PROPERTIES = "properties";
  private static final Set<String> ALLOWED_ENTRY_KEYS =
      Collections.unmodifiableSet(
          new LinkedHashSet<>(Arrays.asList(KEY_NAME, KEY_ENABLED, KEY_PRIORITY, KEY_PROPERTIES)));
  private static final Pattern STRICT_YAML_BOOL =
      Pattern.compile("^(?:true|True|TRUE|false|False|FALSE)$");

  private final Path configPath;
  @Nullable private final Path externalPluginDir;
  @Nullable private final List<FormatLifecyclePlugin> injectedPlugins;
  @Nullable private final List<PluginConfiguration> injectedConfigurations;

  private final Object lifecycleLock = new Object();
  private final List<FormatLifecyclePlugin> openedPlugins = new ArrayList<>();
  private final List<URLClassLoader> externalClassLoaders = new ArrayList<>();

  private volatile RegistrySnapshot snapshot = RegistrySnapshot.EMPTY;

  /**
   * Creates a manager using standard AMS paths ({@code conf/plugins/lifecycle-plugins.yaml} and
   * {@code plugin/lifecycle-plugins}) and SPI discovery.
   */
  public FormatLifecyclePluginManager() {
    this(defaultConfigPath(), defaultExternalPluginDir(), null, null);
  }

  /** Creates a manager reading configuration from {@code configPath} with standard discovery. */
  public FormatLifecyclePluginManager(Path configPath) {
    this(
        Objects.requireNonNull(configPath, "configPath must not be null"),
        defaultExternalPluginDir(),
        null,
        null);
  }

  /**
   * Creates a manager reading configuration from {@code configPath} and scanning {@code
   * externalPluginDir} for external plugin JARs.
   */
  public FormatLifecyclePluginManager(Path configPath, @Nullable Path externalPluginDir) {
    this(
        Objects.requireNonNull(configPath, "configPath must not be null"),
        externalPluginDir,
        null,
        null);
  }

  /**
   * Creates a manager reading configuration from {@code configPath} over pre-discovered {@code
   * plugins} without performing external JAR discovery.
   */
  public FormatLifecyclePluginManager(Path configPath, Iterable<FormatLifecyclePlugin> plugins) {
    this(
        Objects.requireNonNull(configPath, "configPath must not be null"),
        null,
        Objects.requireNonNull(plugins, "plugins must not be null"),
        null);
  }

  /**
   * Creates a manager using explicit {@code configPath}, optional {@code externalPluginDir}, and
   * optional pre-discovered {@code plugins}.
   */
  public FormatLifecyclePluginManager(
      Path configPath,
      @Nullable Path externalPluginDir,
      @Nullable Iterable<FormatLifecyclePlugin> plugins) {
    this(
        Objects.requireNonNull(configPath, "configPath must not be null"),
        externalPluginDir,
        plugins,
        null);
  }

  /**
   * Creates a manager backed by pre-discovered {@code plugins} and explicit {@code configurations}
   * without reading a YAML file from disk.
   */
  @VisibleForTesting
  public FormatLifecyclePluginManager(
      Iterable<FormatLifecyclePlugin> plugins, List<PluginConfiguration> configurations) {
    this(
        defaultConfigPath(),
        null,
        Objects.requireNonNull(plugins, "plugins must not be null"),
        Objects.requireNonNull(configurations, "configurations must not be null"));
  }

  private FormatLifecyclePluginManager(
      Path configPath,
      @Nullable Path externalPluginDir,
      @Nullable Iterable<FormatLifecyclePlugin> plugins,
      @Nullable List<PluginConfiguration> configurations) {
    this.configPath = configPath;
    this.externalPluginDir = externalPluginDir;
    if (plugins == null) {
      this.injectedPlugins = null;
    } else {
      List<FormatLifecyclePlugin> copied = new ArrayList<>();
      for (FormatLifecyclePlugin plugin : plugins) {
        if (plugin != null) {
          copied.add(plugin);
        }
      }
      this.injectedPlugins = Collections.unmodifiableList(copied);
    }
    this.injectedConfigurations =
        configurations == null
            ? null
            : Collections.unmodifiableList(new ArrayList<>(configurations));
  }

  /** Initializes with empty server configuration and no execute engines. */
  public void initialize() {
    initialize(new Configurations(), Collections.emptyList());
  }

  /** Initializes with {@code serviceConfig} and no execute engines. */
  public void initialize(Configurations serviceConfig) {
    initialize(serviceConfig, Collections.emptyList());
  }

  /**
   * Initializes with {@code serviceConfig} and the engines exposed by {@code executeEngineManager}.
   */
  public void initialize(
      Configurations serviceConfig, @Nullable ExecuteEngineManager executeEngineManager) {
    initialize(
        serviceConfig,
        executeEngineManager == null
            ? Collections.emptyList()
            : executeEngineManager.listExecuteEngines());
  }

  /**
   * Executes the 7-step transactional plugin startup sequence and atomically publishes the
   * resulting immutable registry.
   */
  public void initialize(
      @Nullable Configurations serviceConfig, @Nullable Collection<ExecuteEngine> executeEngines) {
    synchronized (lifecycleLock) {
      if (snapshot.initialized) {
        throw new IllegalStateException(
            "FormatLifecyclePluginManager is already initialized; call close() before re-initializing");
      }

      List<URLClassLoader> createdClassLoaders = new ArrayList<>();
      List<FormatLifecyclePlugin> newlyOpened = new ArrayList<>();
      try {
        // Step 1: Discover all available plugins without mutating or opening disabled ones.
        Map<String, FormatLifecyclePlugin> discovered = discoverPlugins(createdClassLoaders);

        // Step 2: Parse & validate all YAML entries and invoke validateProperties on every
        // configured plugin (enabled and disabled) BEFORE calling open() on any plugin.
        List<PluginConfiguration> parsedConfigs = parseAndValidateAll(discovered);

        Map<String, PluginConfiguration> configsByName = new LinkedHashMap<>();
        List<PluginConfiguration> enabledConfigs = new ArrayList<>();
        for (PluginConfiguration config : parsedConfigs) {
          configsByName.put(config.getName(), config);
          if (config.isEnabled()) {
            enabledConfigs.add(config);
          }
        }
        enabledConfigs.sort(
            Comparator.comparingInt(PluginConfiguration::getPriority)
                .thenComparing(PluginConfiguration::getName));

        // Step 3: Reject overlapping TableFormat ownership among enabled plugins before opening.
        validateFormatOwnership(enabledConfigs, discovered);

        // Step 4: Open enabled plugins in ascending priority (tie-broken by plugin name).
        Map<String, FormatLifecyclePlugin> enabledByName = new LinkedHashMap<>();
        Map<TableFormat, FormatLifecyclePlugin> enabledByFormat = new LinkedHashMap<>();
        for (PluginConfiguration config : enabledConfigs) {
          FormatLifecyclePlugin plugin = discovered.get(config.getName());
          try (ClassLoaderContext ignored = new ClassLoaderContext(plugin)) {
            try {
              plugin.open(config.getProperties());
            } catch (Throwable openFailure) {
              try {
                plugin.close();
              } catch (Throwable closeFailure) {
                LOG.error(
                    "Error closing lifecycle plugin '{}' after failed open() during startup",
                    plugin.name(),
                    closeFailure);
                if (closeFailure != openFailure) {
                  openFailure.addSuppressed(closeFailure);
                }
              }
              throw openFailure;
            }
          }
          newlyOpened.add(plugin);
          enabledByName.put(config.getName(), plugin);
          registerFormats(plugin, enabledByFormat);
        }

        // Step 5: Initialize server runtime settings only for enabled plugins.
        Configurations effectiveConfig =
            serviceConfig != null ? serviceConfig : new Configurations();
        for (FormatLifecyclePlugin plugin : newlyOpened) {
          try (ClassLoaderContext ignored = new ClassLoaderContext(plugin)) {
            plugin.initializeServerRuntime(effectiveConfig);
          }
        }

        // Step 6: Inject available execute engines only into enabled plugins.
        Collection<ExecuteEngine> effectiveEngines =
            executeEngines == null
                ? Collections.emptyList()
                : Collections.unmodifiableList(new ArrayList<>(executeEngines));
        for (FormatLifecyclePlugin plugin : newlyOpened) {
          try (ClassLoaderContext ignored = new ClassLoaderContext(plugin)) {
            plugin.availableExecuteEngines(effectiveEngines);
          }
        }

        // Step 7: Atomically publish the immutable registry snapshot.
        this.openedPlugins.clear();
        this.openedPlugins.addAll(newlyOpened);
        this.externalClassLoaders.clear();
        this.externalClassLoaders.addAll(createdClassLoaders);
        this.snapshot =
            new RegistrySnapshot(
                true,
                newlyOpened,
                enabledByName,
                enabledByFormat,
                configsByName,
                discovered.keySet());
        LOG.info(
            "Initialized FormatLifecyclePluginManager with enabled plugins {} for formats {}",
            enabledByName.keySet(),
            enabledByFormat.keySet());
      } catch (Throwable failure) {
        this.snapshot = RegistrySnapshot.EMPTY;
        this.openedPlugins.clear();
        this.externalClassLoaders.clear();
        rollbackOpenedPlugins(newlyOpened, createdClassLoaders, failure);
        if (failure instanceof RuntimeException) {
          throw (RuntimeException) failure;
        }
        if (failure instanceof Error) {
          throw (Error) failure;
        }
        throw new IllegalStateException(
            "Failed to initialize FormatLifecyclePluginManager", failure);
      }
    }
  }

  /**
   * Closes all opened plugins in reverse installation order and clears the published registry so
   * subsequent HA leader re-elections can safely re-initialize this manager.
   */
  @Override
  public void close() {
    synchronized (lifecycleLock) {
      this.snapshot = RegistrySnapshot.EMPTY;
      List<FormatLifecyclePlugin> toClose = new ArrayList<>(this.openedPlugins);
      this.openedPlugins.clear();
      List<URLClassLoader> loadersToClose = new ArrayList<>(this.externalClassLoaders);
      this.externalClassLoaders.clear();

      Throwable primaryFailure = null;
      for (int i = toClose.size() - 1; i >= 0; i--) {
        FormatLifecyclePlugin plugin = toClose.get(i);
        try (ClassLoaderContext ignored = new ClassLoaderContext(plugin)) {
          plugin.close();
        } catch (Throwable closeFailure) {
          LOG.error("Error when closing lifecycle plugin '{}'", plugin.name(), closeFailure);
          if (primaryFailure == null) {
            primaryFailure = closeFailure;
          } else if (closeFailure != primaryFailure) {
            primaryFailure.addSuppressed(closeFailure);
          }
        }
      }
      primaryFailure = closeClassLoadersQuietly(loadersToClose, primaryFailure);
      if (primaryFailure instanceof RuntimeException) {
        throw (RuntimeException) primaryFailure;
      }
      if (primaryFailure instanceof Error) {
        throw (Error) primaryFailure;
      }
    }
  }

  /** Returns whether this manager currently holds a published initialized registry. */
  public boolean isInitialized() {
    return snapshot.initialized;
  }

  /** Returns the configuration file path configured for this manager. */
  public Path getConfigPath() {
    return configPath;
  }

  /** Returns an immutable list of all enabled plugins in installation order. */
  public List<FormatLifecyclePlugin> listEnabledPlugins() {
    return snapshot.enabledPlugins;
  }

  /** Alias for {@link #listEnabledPlugins()}. */
  public List<FormatLifecyclePlugin> allEnabledPlugins() {
    return snapshot.enabledPlugins;
  }

  /** Returns the enabled plugin owning {@code format}, or {@code null} if none is active. */
  @Nullable
  public FormatLifecyclePlugin getPluginForFormat(@Nullable TableFormat format) {
    return format == null ? null : snapshot.pluginsByFormat.get(format);
  }

  /** Returns the enabled plugin owning {@code format}, if present. */
  public Optional<FormatLifecyclePlugin> findPlugin(@Nullable TableFormat format) {
    return Optional.ofNullable(getPluginForFormat(format));
  }

  /** Returns the enabled plugin registered under {@code pluginName}, or {@code null}. */
  @Nullable
  public FormatLifecyclePlugin getPlugin(@Nullable String pluginName) {
    return pluginName == null ? null : snapshot.enabledPluginsByName.get(pluginName);
  }

  /** Returns the enabled plugin registered under {@code pluginName}, if present. */
  public Optional<FormatLifecyclePlugin> findPlugin(@Nullable String pluginName) {
    return Optional.ofNullable(getPlugin(pluginName));
  }

  /** Returns an immutable map of {@link TableFormat} to its owning enabled plugin. */
  public Map<TableFormat, FormatLifecyclePlugin> pluginsByFormat() {
    return snapshot.pluginsByFormat;
  }

  /** Returns an immutable map of plugin name to enabled {@link FormatLifecyclePlugin}. */
  public Map<String, FormatLifecyclePlugin> pluginsByName() {
    return snapshot.enabledPluginsByName;
  }

  /** Returns whether an enabled plugin currently owns {@code format}. */
  public boolean isFormatEnabled(@Nullable TableFormat format) {
    return format != null && snapshot.pluginsByFormat.containsKey(format);
  }

  /**
   * Returns whether optimizing is enabled for {@code format} (an enabled plugin owns {@code
   * format}, {@link FormatLifecyclePlugin#isOptimizingEnabled(TableFormat)} is {@code true}, and an
   * optimizing-lane {@link TableActionClass} is declared).
   */
  public boolean isOptimizingEnabled(@Nullable TableFormat format) {
    if (format == null) {
      return false;
    }
    FormatLifecyclePlugin plugin = snapshot.pluginsByFormat.get(format);
    if (plugin == null) {
      return false;
    }
    try (ClassLoaderContext ignored = new ClassLoaderContext(plugin)) {
      return supportsPluginOptimizing(plugin, format);
    }
  }

  /**
   * Returns whether {@code runtime} is eligible for optimizing according to the loaded plugin,
   * plugin optimizing switch, declared optimizing capability, and {@link
   * FormatLifecyclePlugin#isOptimizingEligible(TableRuntime)}.
   *
   * <p>Runtime exceptions thrown by {@link
   * FormatLifecyclePlugin#isOptimizingEligible(TableRuntime)} propagate so metric collectors can
   * isolate per-table evaluation failures explicitly.
   */
  public boolean isOptimizingEligible(@Nullable TableRuntime runtime) {
    if (runtime == null) {
      return false;
    }
    TableFormat format = runtime.getFormat();
    if (format == null) {
      return false;
    }
    FormatLifecyclePlugin plugin = snapshot.pluginsByFormat.get(format);
    if (plugin == null) {
      return false;
    }
    try (ClassLoaderContext ignored = new ClassLoaderContext(plugin)) {
      return supportsPluginOptimizing(plugin, format) && plugin.isOptimizingEligible(runtime);
    }
  }

  /** Returns an immutable set of all plugin names discovered during initialization. */
  public Set<String> getAllDiscoveredPluginNames() {
    return snapshot.discoveredPluginNames;
  }

  /** Returns whether {@code pluginName} is currently enabled and published. */
  public boolean isPluginEnabled(@Nullable String pluginName) {
    return pluginName != null && snapshot.enabledPluginsByName.containsKey(pluginName);
  }

  /** Returns the validated configuration for {@code pluginName} if configured. */
  public Optional<PluginConfiguration> getPluginConfiguration(@Nullable String pluginName) {
    if (pluginName == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(snapshot.configsByName.get(pluginName));
  }

  private static boolean supportsPluginOptimizing(
      FormatLifecyclePlugin plugin, TableFormat format) {
    if (!plugin.isOptimizingEnabled(format)) {
      return false;
    }
    Set<TableActionClass> actionClasses = plugin.supportedActionClasses(format);
    return actionClasses != null
        && actionClasses.stream()
            .filter(Objects::nonNull)
            .anyMatch(TableActionClass::isOptimizingLane);
  }

  private Map<String, FormatLifecyclePlugin> discoverPlugins(
      List<URLClassLoader> createdClassLoaders) {
    Map<String, FormatLifecyclePlugin> discovered = new LinkedHashMap<>();
    if (injectedPlugins != null) {
      for (FormatLifecyclePlugin plugin : injectedPlugins) {
        String name = requireValidPluginName(plugin);
        FormatLifecyclePlugin existing = discovered.putIfAbsent(name, plugin);
        if (existing != null) {
          throw new PluginConfigurationException(
              String.format(
                  "Duplicate FormatLifecyclePlugin name '%s' discovered: existing=%s, duplicate=%s",
                  name, existing.getClass().getName(), plugin.getClass().getName()));
        }
      }
      return discovered;
    }

    ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
    try {
      ServiceLoader<FormatLifecyclePlugin> builtInLoader =
          ServiceLoader.load(FormatLifecyclePlugin.class, contextClassLoader);
      Set<String> builtInNames = new LinkedHashSet<>();
      for (FormatLifecyclePlugin plugin : builtInLoader) {
        String name = requireValidPluginName(plugin);
        if (!builtInNames.add(name)) {
          FormatLifecyclePlugin existing = discovered.get(name);
          throw new PluginConfigurationException(
              String.format(
                  "Duplicate FormatLifecyclePlugin name '%s' on classpath: existing=%s, duplicate=%s",
                  name, existing.getClass().getName(), plugin.getClass().getName()));
        }
        discovered.put(name, plugin);
      }
    } catch (ServiceConfigurationError e) {
      throw new LoadingPluginException("Failed to discover built-in FormatLifecyclePlugins", e);
    }

    if (externalPluginDir != null
        && Files.exists(externalPluginDir)
        && Files.isDirectory(externalPluginDir)) {
      List<Path> entries = new ArrayList<>();
      try (Stream<Path> stream = Files.list(externalPluginDir)) {
        stream.sorted(Comparator.comparing(Path::toString)).forEach(entries::add);
      } catch (IOException e) {
        throw new LoadingPluginException(
            "Failed to list external lifecycle plugin directory: " + externalPluginDir, e);
      }
      for (Path entry : entries) {
        File file = entry.toFile();
        if (file.isFile() && file.getName().endsWith(".jar")) {
          URL[] urls = new URL[] {fileToUrl(file)};
          loadExternalPlugins(urls, contextClassLoader, discovered, createdClassLoaders);
        } else if (file.isDirectory()) {
          File[] jarFiles = file.listFiles((dir, name) -> name.endsWith(".jar"));
          if (jarFiles != null && jarFiles.length > 0) {
            Arrays.sort(jarFiles, Comparator.comparing(File::getName));
            URL[] urls = new URL[jarFiles.length];
            for (int i = 0; i < jarFiles.length; i++) {
              urls[i] = fileToUrl(jarFiles[i]);
            }
            loadExternalPlugins(urls, contextClassLoader, discovered, createdClassLoaders);
          }
        }
      }
    }
    return discovered;
  }

  private void loadExternalPlugins(
      URL[] urls,
      ClassLoader parentClassLoader,
      Map<String, FormatLifecyclePlugin> discovered,
      List<URLClassLoader> createdClassLoaders) {
    URLClassLoader pluginClassLoader = new URLClassLoader(urls, parentClassLoader);
    createdClassLoaders.add(pluginClassLoader);
    try {
      ServiceLoader<FormatLifecyclePlugin> loader =
          ServiceLoader.load(FormatLifecyclePlugin.class, pluginClassLoader);
      for (FormatLifecyclePlugin plugin : loader) {
        String name = requireValidPluginName(plugin);
        FormatLifecyclePlugin existing = discovered.get(name);
        if (existing == null) {
          discovered.put(name, plugin);
        } else if (!existing.getClass().equals(plugin.getClass())) {
          throw new PluginConfigurationException(
              String.format(
                  "Conflicting FormatLifecyclePlugin name '%s' from external plugin: existing=%s, duplicate=%s",
                  name, existing.getClass().getName(), plugin.getClass().getName()));
        }
      }
    } catch (ServiceConfigurationError e) {
      throw new LoadingPluginException("Failed to load external FormatLifecyclePlugin JAR", e);
    }
  }

  private List<PluginConfiguration> parseAndValidateAll(
      Map<String, FormatLifecyclePlugin> discovered) {
    List<PluginConfiguration> configs = parseConfigurationEntries();
    Set<String> seenNames = new LinkedHashSet<>();
    for (PluginConfiguration config : configs) {
      String name = config.getName();
      if (name == null || name.trim().isEmpty()) {
        throw new PluginConfigurationException("Lifecycle plugin entry must declare a valid name");
      }
      if (config.getPriority() < 0) {
        throw new PluginConfigurationException(
            String.format(
                "Plugin '%s' has invalid negative priority %d (must be >= 0).",
                name, config.getPriority()));
      }
      if (!seenNames.add(name)) {
        throw new PluginConfigurationException(
            String.format(
                "Duplicate lifecycle plugin configuration for '%s' in '%s'.", name, configPath));
      }
      FormatLifecyclePlugin plugin = discovered.get(name);
      if (plugin == null) {
        throw new PluginConfigurationException(
            String.format(
                "Unknown lifecycle plugin '%s' configured in '%s'; discovered plugins are %s.",
                name, configPath, discovered.keySet()));
      }
      try (ClassLoaderContext ignored = new ClassLoaderContext(plugin)) {
        plugin.validateProperties(config.getProperties());
      }
    }
    return configs;
  }

  private List<PluginConfiguration> parseConfigurationEntries() {
    if (injectedConfigurations != null) {
      if (injectedConfigurations.isEmpty()) {
        throw new PluginConfigurationException(
            "Lifecycle plugin configuration must contain at least one plugin definition.");
      }
      return injectedConfigurations;
    }

    Path legacyPath =
        configPath.getParent() != null
            ? configPath.getParent().resolve(LEGACY_CONFIG_FILE_NAME)
            : Paths.get(LEGACY_CONFIG_FILE_NAME);
    boolean hasNewConfig = Files.exists(configPath);
    boolean hasLegacyConfig = Files.exists(legacyPath);

    if (hasNewConfig && hasLegacyConfig) {
      LOG.warn(
          "Deprecated plugin configuration '{}' detected alongside '{}'; ignoring '{}' and loading '{}' exclusively. "
              + "Please remove '{}' once migration is verified.",
          legacyPath,
          configPath,
          legacyPath,
          configPath,
          legacyPath);
    } else if (!hasNewConfig && hasLegacyConfig) {
      throw new PluginConfigurationException(
          String.format(
              "Legacy plugin configuration '%s' found without '%s'. '%s' is deprecated and no longer supported; "
                  + "please migrate your format configurations to '%s' under top-level key '%s:'.",
              legacyPath, configPath, LEGACY_CONFIG_FILE_NAME, CONFIG_FILE_NAME, TOP_LEVEL_KEY));
    } else if (!hasNewConfig) {
      throw new PluginConfigurationException(
          String.format(
              "Lifecycle plugin configuration file '%s' is missing; refusing to initialize an empty plugin registry.",
              configPath));
    }

    if (!Files.isRegularFile(configPath)) {
      throw new PluginConfigurationException(
          "Lifecycle plugin configuration path is not a regular file: " + configPath);
    }

    LoaderOptions loaderOptions = new LoaderOptions();
    loaderOptions.setAllowDuplicateKeys(false);
    DumperOptions dumperOptions = new DumperOptions();
    Yaml yaml =
        new Yaml(
            new StrictYamlConstructor(loaderOptions),
            new Representer(dumperOptions),
            dumperOptions,
            loaderOptions,
            new StrictBooleanResolver());
    Object rawRoot;
    try (InputStream input = Files.newInputStream(configPath)) {
      rawRoot = yaml.load(input);
    } catch (YAMLException e) {
      throw new PluginConfigurationException(
          String.format(
              "Invalid YAML syntax in lifecycle plugin configuration '%s': %s",
              configPath, e.getMessage()),
          e);
    } catch (IOException e) {
      throw new LoadingPluginException(
          "Failed to read lifecycle plugin configuration file: " + configPath, e);
    }

    if (!(rawRoot instanceof Map<?, ?>)) {
      throw new PluginConfigurationException(
          String.format(
              "Lifecycle plugin configuration '%s' must be a YAML mapping with top-level key '%s:'.",
              configPath, TOP_LEVEL_KEY));
    }

    Map<?, ?> rootMap = (Map<?, ?>) rawRoot;
    if (rootMap.size() != 1 || !rootMap.containsKey(TOP_LEVEL_KEY)) {
      throw new PluginConfigurationException(
          String.format(
              "Lifecycle plugin configuration '%s' must declare sole top-level key '%s', found: %s.",
              configPath, TOP_LEVEL_KEY, rootMap.keySet()));
    }

    Object rawList = rootMap.get(TOP_LEVEL_KEY);
    if (!(rawList instanceof List<?>)) {
      throw new PluginConfigurationException(
          String.format(
              "Top-level key '%s' in '%s' must map to a non-empty list of plugin configurations.",
              TOP_LEVEL_KEY, configPath));
    }

    List<?> entries = (List<?>) rawList;
    if (entries.isEmpty()) {
      throw new PluginConfigurationException(
          String.format(
              "Top-level key '%s' in '%s' must contain at least one plugin configuration.",
              TOP_LEVEL_KEY, configPath));
    }

    List<PluginConfiguration> parsed = new ArrayList<>(entries.size());
    for (int i = 0; i < entries.size(); i++) {
      parsed.add(parsePluginEntry(entries.get(i), i));
    }
    return parsed;
  }

  private PluginConfiguration parsePluginEntry(Object rawEntry, int index) {
    if (!(rawEntry instanceof Map<?, ?>)) {
      throw new PluginConfigurationException(
          String.format(
              "Plugin entry at index %d in '%s' must be a YAML mapping.", index, configPath));
    }
    Map<?, ?> entryMap = (Map<?, ?>) rawEntry;
    for (Object rawKey : entryMap.keySet()) {
      if (!(rawKey instanceof String) || !ALLOWED_ENTRY_KEYS.contains(rawKey)) {
        throw new PluginConfigurationException(
            String.format(
                "Unknown field '%s' in plugin entry at index %d in '%s'; allowed fields are %s.",
                rawKey, index, configPath, ALLOWED_ENTRY_KEYS));
      }
    }

    Object rawName = entryMap.get(KEY_NAME);
    if (!(rawName instanceof String) || ((String) rawName).trim().isEmpty()) {
      throw new PluginConfigurationException(
          String.format(
              "Plugin entry at index %d in '%s' must declare a non-empty string '%s'.",
              index, configPath, KEY_NAME));
    }
    String name = (String) rawName;
    if (!name.equals(name.trim())) {
      throw new PluginConfigurationException(
          String.format(
              "Plugin name '%s' at index %d in '%s' must not have leading or trailing whitespace.",
              name, index, configPath));
    }

    boolean enabled = true;
    if (entryMap.containsKey(KEY_ENABLED)) {
      Object rawEnabled = entryMap.get(KEY_ENABLED);
      if (!(rawEnabled instanceof Boolean)) {
        throw new PluginConfigurationException(
            String.format(
                "Plugin '%s' in '%s' has non-boolean '%s' value: %s.",
                name, configPath, KEY_ENABLED, rawEnabled));
      }
      enabled = (Boolean) rawEnabled;
    }

    int priority = 0;
    if (entryMap.containsKey(KEY_PRIORITY)) {
      Object rawPriority = entryMap.get(KEY_PRIORITY);
      if (!(rawPriority instanceof Integer)) {
        throw new PluginConfigurationException(
            String.format(
                "Plugin '%s' in '%s' has invalid non-integer '%s' value: %s.",
                name, configPath, KEY_PRIORITY, rawPriority));
      }
      priority = (Integer) rawPriority;
      if (priority < 0) {
        throw new PluginConfigurationException(
            String.format(
                "Plugin '%s' in '%s' has invalid negative '%s' value: %d (must be >= 0).",
                name, configPath, KEY_PRIORITY, priority));
      }
    }

    Map<String, String> properties = new LinkedHashMap<>();
    if (entryMap.containsKey(KEY_PROPERTIES)) {
      Object rawProperties = entryMap.get(KEY_PROPERTIES);
      if (rawProperties != null) {
        if (!(rawProperties instanceof Map<?, ?>)) {
          throw new PluginConfigurationException(
              String.format(
                  "Plugin '%s' in '%s' must define '%s' as a flat key-value map.",
                  name, configPath, KEY_PROPERTIES));
        }
        Map<?, ?> rawPropMap = (Map<?, ?>) rawProperties;
        for (Map.Entry<?, ?> propEntry : rawPropMap.entrySet()) {
          Object rawPropKey = propEntry.getKey();
          if (!(rawPropKey instanceof String) || ((String) rawPropKey).trim().isEmpty()) {
            throw new PluginConfigurationException(
                String.format(
                    "Plugin '%s' in '%s' contains invalid property key: %s.",
                    name, configPath, rawPropKey));
          }
          String propKey = (String) rawPropKey;
          Object rawPropVal = propEntry.getValue();
          if (!(rawPropVal instanceof String
              || rawPropVal instanceof Boolean
              || rawPropVal instanceof Number)) {
            throw new PluginConfigurationException(
                String.format(
                    "Plugin '%s' in '%s' has invalid value for property '%s': %s.",
                    name, configPath, propKey, rawPropVal));
          }
          properties.put(propKey, String.valueOf(rawPropVal));
        }
      }
    }

    return new PluginConfiguration(
        name, enabled, priority, Collections.unmodifiableMap(properties));
  }

  private void validateFormatOwnership(
      List<PluginConfiguration> enabledConfigs, Map<String, FormatLifecyclePlugin> discovered) {
    Map<TableFormat, FormatLifecyclePlugin> claimedFormats = new LinkedHashMap<>();
    for (PluginConfiguration config : enabledConfigs) {
      FormatLifecyclePlugin plugin = discovered.get(config.getName());
      registerFormats(plugin, claimedFormats);
    }
  }

  private void registerFormats(
      FormatLifecyclePlugin plugin, Map<TableFormat, FormatLifecyclePlugin> claimedFormats) {
    Set<TableFormat> formats;
    try (ClassLoaderContext ignored = new ClassLoaderContext(plugin)) {
      formats = plugin.supportedFormats();
    }
    if (formats == null) {
      return;
    }
    for (TableFormat format : formats) {
      if (format == null) {
        continue;
      }
      FormatLifecyclePlugin existing = claimedFormats.putIfAbsent(format, plugin);
      if (existing != null && existing != plugin) {
        throw new PluginConfigurationException(
            String.format(
                "Conflicting TableFormat ownership for %s: enabled plugins '%s' and '%s' both claim it.",
                format, existing.name(), plugin.name()));
      }
    }
  }

  private void rollbackOpenedPlugins(
      List<FormatLifecyclePlugin> newlyOpened,
      List<URLClassLoader> createdClassLoaders,
      Throwable primaryFailure) {
    for (int i = newlyOpened.size() - 1; i >= 0; i--) {
      FormatLifecyclePlugin plugin = newlyOpened.get(i);
      try (ClassLoaderContext ignored = new ClassLoaderContext(plugin)) {
        plugin.close();
      } catch (Throwable closeFailure) {
        LOG.error(
            "Error closing lifecycle plugin '{}' during startup rollback",
            plugin.name(),
            closeFailure);
        if (closeFailure != primaryFailure) {
          primaryFailure.addSuppressed(closeFailure);
        }
      }
    }
    closeClassLoadersQuietly(createdClassLoaders, primaryFailure);
  }

  private static Throwable closeClassLoadersQuietly(
      List<URLClassLoader> loaders, @Nullable Throwable primaryFailure) {
    Throwable failure = primaryFailure;
    for (int i = loaders.size() - 1; i >= 0; i--) {
      URLClassLoader loader = loaders.get(i);
      try {
        loader.close();
      } catch (IOException closeError) {
        LOG.warn("Failed to close external lifecycle plugin classloader", closeError);
        if (failure != null && closeError != failure) {
          failure.addSuppressed(closeError);
        }
      }
    }
    return failure;
  }

  private static String requireValidPluginName(FormatLifecyclePlugin plugin) {
    String name = plugin.name();
    if (name == null || name.trim().isEmpty()) {
      throw new PluginConfigurationException(
          "Discovered FormatLifecyclePlugin "
              + plugin.getClass().getName()
              + " returned a null or empty name");
    }
    return name;
  }

  private static URL fileToUrl(File file) {
    try {
      return file.toURI().toURL();
    } catch (MalformedURLException e) {
      throw new LoadingPluginException("Failed to build URL for plugin file: " + file, e);
    }
  }

  private static Path defaultConfigPath() {
    return Paths.get(Environments.getConfigPath(), "plugins", CONFIG_FILE_NAME);
  }

  private static Path defaultExternalPluginDir() {
    return Paths.get(Environments.getPluginPath(), PLUGIN_CATEGORY);
  }

  private static final class StrictBooleanResolver extends Resolver {
    @Override
    public Tag resolve(NodeId kind, String value, boolean implicit) {
      Tag resolved = super.resolve(kind, value, implicit);
      if (resolved == Tag.BOOL && (value == null || !STRICT_YAML_BOOL.matcher(value).matches())) {
        return Tag.STR;
      }
      return resolved;
    }
  }

  private static final class StrictYamlConstructor extends SafeConstructor {
    private StrictYamlConstructor(LoaderOptions loaderOptions) {
      super(loaderOptions);
      this.yamlConstructors.put(
          Tag.BOOL,
          new AbstractConstruct() {
            @Override
            public Object construct(Node node) {
              if (!(node instanceof ScalarNode)) {
                throw new YAMLException("Expected scalar boolean node, got: " + node);
              }
              String scalar = constructScalar((ScalarNode) node);
              if (scalar == null || !STRICT_YAML_BOOL.matcher(scalar).matches()) {
                throw new YAMLException(
                    "Invalid YAML boolean scalar '"
                        + scalar
                        + "'; expected explicit 'true' or 'false'");
              }
              return Boolean.valueOf(scalar.toLowerCase(Locale.ROOT));
            }
          });
    }
  }

  /**
   * Exception thrown when lifecycle plugin configuration or ownership validation fails during
   * manager initialization.
   */
  public static final class PluginConfigurationException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    /** Creates a {@link PluginConfigurationException} with the given detail message. */
    public PluginConfigurationException(String message) {
      super(message);
    }

    /** Creates a {@link PluginConfigurationException} with the given detail message and cause. */
    public PluginConfigurationException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  private static final class RegistrySnapshot {

    private static final RegistrySnapshot EMPTY =
        new RegistrySnapshot(
            false,
            Collections.emptyList(),
            Collections.emptyMap(),
            Collections.emptyMap(),
            Collections.emptyMap(),
            Collections.emptySet());

    private final boolean initialized;
    private final List<FormatLifecyclePlugin> enabledPlugins;
    private final Map<String, FormatLifecyclePlugin> enabledPluginsByName;
    private final Map<TableFormat, FormatLifecyclePlugin> pluginsByFormat;
    private final Map<String, PluginConfiguration> configsByName;
    private final Set<String> discoveredPluginNames;

    private RegistrySnapshot(
        boolean initialized,
        List<FormatLifecyclePlugin> enabledPlugins,
        Map<String, FormatLifecyclePlugin> enabledPluginsByName,
        Map<TableFormat, FormatLifecyclePlugin> pluginsByFormat,
        Map<String, PluginConfiguration> configsByName,
        Set<String> discoveredPluginNames) {
      this.initialized = initialized;
      this.enabledPlugins = Collections.unmodifiableList(new ArrayList<>(enabledPlugins));
      this.enabledPluginsByName =
          Collections.unmodifiableMap(new LinkedHashMap<>(enabledPluginsByName));
      this.pluginsByFormat = Collections.unmodifiableMap(new LinkedHashMap<>(pluginsByFormat));
      this.configsByName = Collections.unmodifiableMap(new LinkedHashMap<>(configsByName));
      this.discoveredPluginNames =
          Collections.unmodifiableSet(new LinkedHashSet<>(discoveredPluginNames));
    }
  }
}
