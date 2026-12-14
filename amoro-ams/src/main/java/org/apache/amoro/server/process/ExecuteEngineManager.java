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

package org.apache.amoro.server.process;

import org.apache.amoro.exception.LoadingPluginException;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.manager.AbstractPluginManager;
import org.apache.amoro.server.manager.ClassLoaderContext;
import org.apache.amoro.server.manager.PluginManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.File;
import java.io.IOException;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Standalone plugin manager for {@link ExecuteEngine} implementations configured under {@code
 * conf/plugins/execute-engines.yaml}, along with shared default remote-maintenance retry constants
 * aligned with {@link AmoroManagementConf}.
 */
public class ExecuteEngineManager implements PluginManager<ExecuteEngine>, AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(ExecuteEngineManager.class);

  public static final String PLUGIN_CATEGORY = "execute-engines";

  public static final int DEFAULT_REMOTE_MAINTENANCE_MAX_RETRY_COUNT =
      AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_MAX_RETRY_COUNT.defaultValue();

  public static final Duration DEFAULT_REMOTE_MAINTENANCE_RETRY_DELAY =
      AmoroManagementConf.LIFECYCLE_REMOTE_MAINTENANCE_RETRY_DELAY.defaultValue();

  public static final long DEFAULT_REMOTE_MAINTENANCE_RETRY_DELAY_SECONDS =
      DEFAULT_REMOTE_MAINTENANCE_RETRY_DELAY.getSeconds();

  public static final int PROCESS_MAX_RETRY_NUMBER = DEFAULT_REMOTE_MAINTENANCE_MAX_RETRY_COUNT;

  public static final long RETRY_DELAY_SECONDS = DEFAULT_REMOTE_MAINTENANCE_RETRY_DELAY_SECONDS;

  private final Object lifecycleLock = new Object();
  private volatile InternalEnginePluginManager delegate;

  /** Creates an {@link ExecuteEngineManager} backed by the {@value #PLUGIN_CATEGORY} category. */
  public ExecuteEngineManager() {}

  /**
   * Discovers, configures, and opens all enabled {@link ExecuteEngine} plugins, closing any
   * already-opened engines in reverse order and releasing external classloaders if startup fails
   * partway through.
   */
  public void initialize() {
    synchronized (lifecycleLock) {
      if (delegate != null) {
        throw new IllegalStateException(
            "ExecuteEngineManager is already initialized; call close() before re-initializing");
      }
      InternalEnginePluginManager candidate = new InternalEnginePluginManager();
      try {
        candidate.initialize();
        this.delegate = candidate;
      } catch (Throwable failure) {
        try {
          closeDelegate(candidate);
        } catch (Throwable closeFailure) {
          if (closeFailure != failure) {
            failure.addSuppressed(closeFailure);
          }
        }
        if (failure instanceof RuntimeException) {
          throw (RuntimeException) failure;
        }
        if (failure instanceof Error) {
          throw (Error) failure;
        }
        throw new IllegalStateException("Failed to initialize ExecuteEngineManager", failure);
      }
    }
  }

  @Override
  public void install(String pluginName) {
    synchronized (lifecycleLock) {
      InternalEnginePluginManager current = this.delegate;
      if (current == null) {
        throw new IllegalStateException(
            "ExecuteEngineManager is not initialized; call initialize() before install()");
      }
      current.install(pluginName);
    }
  }

  @Override
  public void uninstall(String pluginName) {
    if (pluginName == null) {
      return;
    }
    synchronized (lifecycleLock) {
      InternalEnginePluginManager current = this.delegate;
      if (current == null) {
        return;
      }
      current.uninstall(pluginName);
    }
  }

  @Override
  @Nullable
  public ExecuteEngine get(@Nullable String pluginName) {
    if (pluginName == null) {
      return null;
    }
    InternalEnginePluginManager current = this.delegate;
    return current == null ? null : current.get(pluginName);
  }

  @Override
  public List<ExecuteEngine> installedPlugins() {
    InternalEnginePluginManager current = this.delegate;
    return current == null ? Collections.emptyList() : current.installedPlugins();
  }

  /**
   * Closes all installed {@link ExecuteEngine} plugins in strict reverse installation order, closes
   * external plugin classloaders, and releases internal state so {@link #initialize()} can run
   * again.
   */
  @Override
  public void close() {
    synchronized (lifecycleLock) {
      InternalEnginePluginManager toClose = this.delegate;
      this.delegate = null;
      if (toClose == null) {
        return;
      }
      closeDelegate(toClose);
    }
  }

  /**
   * Returns the installed {@link ExecuteEngine} registered under {@code name}, or {@code null} if
   * not installed.
   */
  @Nullable
  public ExecuteEngine getExecuteEngine(@Nullable String name) {
    return get(name);
  }

  /** Returns whether an {@link ExecuteEngine} with {@code name} is currently installed. */
  public boolean hasExecuteEngine(@Nullable String name) {
    return getExecuteEngine(name) != null;
  }

  /** Returns an immutable ordered list of all currently installed {@link ExecuteEngine}s. */
  public List<ExecuteEngine> listExecuteEngines() {
    return Collections.unmodifiableList(installedPlugins());
  }

  /** Returns an immutable name-to-engine map of all currently installed {@link ExecuteEngine}s. */
  public Map<String, ExecuteEngine> executeEngineMap() {
    Map<String, ExecuteEngine> engines = new LinkedHashMap<>();
    for (ExecuteEngine engine : installedPlugins()) {
      if (engine != null && engine.name() != null) {
        engines.put(engine.name(), engine);
      }
    }
    return Collections.unmodifiableMap(engines);
  }

  /** Returns a lookup function resolving installed {@link ExecuteEngine}s by name. */
  public Function<String, ExecuteEngine> engineResolver() {
    return this::getExecuteEngine;
  }

  private static void closeDelegate(InternalEnginePluginManager manager) {
    List<String> order = manager.snapshotInstalledOrder();
    Throwable primaryFailure = null;
    for (int i = order.size() - 1; i >= 0; i--) {
      String pluginName = order.get(i);
      if (pluginName == null) {
        continue;
      }
      try {
        manager.uninstall(pluginName);
      } catch (Throwable failure) {
        LOG.error("Error when closing execute engine: {}", pluginName, failure);
        if (primaryFailure == null) {
          primaryFailure = failure;
        } else if (failure != primaryFailure) {
          primaryFailure.addSuppressed(failure);
        }
      }
    }
    primaryFailure = manager.closeExternalClassLoaders(primaryFailure);
    if (primaryFailure instanceof RuntimeException) {
      throw (RuntimeException) primaryFailure;
    }
    if (primaryFailure instanceof Error) {
      throw (Error) primaryFailure;
    }
    if (primaryFailure != null) {
      throw new IllegalStateException("Failed to close ExecuteEngineManager", primaryFailure);
    }
  }

  private static final class InternalEnginePluginManager
      extends AbstractPluginManager<ExecuteEngine> {

    private final Object installedLock = new Object();
    private final List<String> installedOrder = new ArrayList<>();
    private final Map<String, ExecuteEngine> activeEngines = new ConcurrentHashMap<>();
    private final List<URLClassLoader> externalClassLoaders = new ArrayList<>();

    private InternalEnginePluginManager() {
      super(PLUGIN_CATEGORY);
    }

    @Override
    public void install(String pluginName) {
      ExecuteEngine candidate = getFoundedPlugins().get(pluginName);
      if (candidate != null) {
        try (ClassLoaderContext ignored = new ClassLoaderContext(candidate)) {
          super.install(pluginName);
        }
      } else {
        super.install(pluginName);
      }
      ExecuteEngine installed = super.get(pluginName);
      if (installed != null) {
        synchronized (installedLock) {
          activeEngines.put(pluginName, installed);
          installedOrder.remove(pluginName);
          installedOrder.add(pluginName);
        }
      }
    }

    @Override
    public void uninstall(String pluginName) {
      if (pluginName == null) {
        return;
      }
      ExecuteEngine engine;
      synchronized (installedLock) {
        installedOrder.remove(pluginName);
        engine = activeEngines.remove(pluginName);
      }
      if (engine == null) {
        engine = super.get(pluginName);
      }
      if (engine == null) {
        return;
      }
      try (ClassLoaderContext ignored = new ClassLoaderContext(engine)) {
        super.uninstall(pluginName);
      }
    }

    @Override
    @Nullable
    public ExecuteEngine get(@Nullable String pluginName) {
      return pluginName == null ? null : activeEngines.get(pluginName);
    }

    @Override
    public List<ExecuteEngine> installedPlugins() {
      return installedPluginsStream().collect(Collectors.toList());
    }

    @Override
    protected Stream<ExecuteEngine> installedPluginsStream() {
      List<String> order = snapshotInstalledOrder();
      List<ExecuteEngine> engines = new ArrayList<>(order.size());
      for (String name : order) {
        ExecuteEngine engine = activeEngines.get(name);
        if (engine != null) {
          engines.add(engine);
        }
      }
      return engines.stream();
    }

    @Override
    protected void findSingleJarExternalPlugins(File pluginJarFile, ClassLoader parentClassLoader) {
      try {
        loadExternalFromUrls(new URL[] {pluginJarFile.toURI().toURL()}, parentClassLoader);
      } catch (MalformedURLException e) {
        throw new LoadingPluginException("Failed when load plugin", e);
      }
    }

    @Override
    protected void findClasspathExternalPlugins(
        File pluginClasspath, ClassLoader parentClassLoader) {
      File[] files = pluginClasspath.listFiles((dir, name) -> name.endsWith(".jar"));
      if (files == null || files.length == 0) {
        return;
      }
      Arrays.sort(files, Comparator.comparing(File::getName));
      URL[] urls = new URL[files.length];
      for (int i = 0; i < files.length; i++) {
        try {
          urls[i] = files[i].toURI().toURL();
        } catch (MalformedURLException e) {
          throw new LoadingPluginException("Failed when load plugin", e);
        }
      }
      loadExternalFromUrls(urls, parentClassLoader);
    }

    private void loadExternalFromUrls(URL[] urls, ClassLoader parentClassLoader) {
      URLClassLoader pluginClassLoader = new URLClassLoader(urls, parentClassLoader);
      externalClassLoaders.add(pluginClassLoader);
      try {
        ServiceLoader<ExecuteEngine> loader =
            ServiceLoader.load(ExecuteEngine.class, pluginClassLoader);
        for (ExecuteEngine plugin : loader) {
          ExecuteEngine exists = getFoundedPlugins().putIfAbsent(plugin.name(), plugin);
          if (exists != null && !exists.getClass().equals(plugin.getClass())) {
            throw new IllegalStateException(
                "Plugin name "
                    + plugin.name()
                    + " conflict, current plugin class: "
                    + plugin.getClass().getName()
                    + ", existing plugin class"
                    + exists.getClass().getName());
          }
        }
      } catch (ServiceConfigurationError e) {
        throw new LoadingPluginException("Failed to load external ExecuteEngine plugin", e);
      }
    }

    private List<String> snapshotInstalledOrder() {
      synchronized (installedLock) {
        return new ArrayList<>(installedOrder);
      }
    }

    @Nullable
    private Throwable closeExternalClassLoaders(@Nullable Throwable primaryFailure) {
      Throwable failure = primaryFailure;
      for (int i = externalClassLoaders.size() - 1; i >= 0; i--) {
        URLClassLoader loader = externalClassLoaders.get(i);
        try {
          loader.close();
        } catch (IOException closeError) {
          LOG.warn("Failed to close external execute engine classloader", closeError);
          if (failure != null && closeError != failure) {
            failure.addSuppressed(closeError);
          }
        }
      }
      externalClassLoaders.clear();
      return failure;
    }
  }
}
