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

package org.apache.amoro.server;

import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.formats.iceberg.controlplane.IcebergFormatLifecyclePlugin;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.manager.EventsManager;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.manager.MetricManager;
import org.apache.amoro.server.manager.PluginConfiguration;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.table.TableRuntimeFactory;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;

import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public abstract class AMSServiceTestBase extends AMSManagerTestBase {
  // Normal optimizer tests may block in pollTask for 3 seconds. Keep the heartbeat timeout well
  // outside that window so CI scheduling delays do not turn unrelated tests into expiry tests.
  private static final Duration DEFAULT_OPTIMIZER_HEARTBEAT_TIMEOUT = Duration.ofSeconds(10);

  private static DefaultTableService TABLE_SERVICE = null;
  private static DefaultOptimizingService OPTIMIZING_SERVICE = null;
  private static FormatLifecyclePluginManager PLUGIN_MANAGER = null;
  private static ExecuteEngineManager ENGINE_MANAGER = null;

  @BeforeClass
  public static void initTableService() {
    initTableService(DEFAULT_OPTIMIZER_HEARTBEAT_TIMEOUT);
  }

  protected static void initTableService(Duration optimizerHeartbeatTimeout) {
    initTableService(optimizerHeartbeatTimeout, new DefaultTableRuntimeFactory());
  }

  protected static void initTableService(
      Duration optimizerHeartbeatTimeout, TableRuntimeFactory runtimeFactory) {
    try {
      Configurations configurations = new Configurations();
      configurations.set(AmoroManagementConf.OPTIMIZER_HB_TIMEOUT, optimizerHeartbeatTimeout);
      configurations.set(
          AmoroManagementConf.OPTIMIZER_TASK_EXECUTE_TIMEOUT, Duration.ofMillis(30000L));
      // must stay above OPTIMIZER_POLLING_TIMEOUT (3s): a blocking pollTask waiting out its full
      // timeout would otherwise pick up the task the keeper reset by ack-timeout in the meantime
      configurations.set(AmoroManagementConf.OPTIMIZER_TASK_ACK_TIMEOUT, Duration.ofMillis(5000L));
      configurations.set(
          AmoroManagementConf.OPTIMIZER_GROUP_MIN_PARALLELISM_CHECK_INTERVAL,
          Duration.ofMillis(10L));
      ENGINE_MANAGER = new ExecuteEngineManager();
      Map<String, String> icebergProps = new HashMap<>();
      icebergProps.put(IcebergFormatLifecyclePlugin.OPTIMIZING_ENABLED_KEY, "true");
      icebergProps.put(IcebergFormatLifecyclePlugin.EXPIRE_SNAPSHOTS_ENABLED_KEY, "false");
      icebergProps.put(IcebergFormatLifecyclePlugin.CLEAN_ORPHAN_FILES_ENABLED_KEY, "false");
      icebergProps.put(
          IcebergFormatLifecyclePlugin.CLEAN_DANGLING_DELETE_FILES_ENABLED_KEY, "false");
      icebergProps.put(IcebergFormatLifecyclePlugin.EXPIRE_DATA_ENABLED_KEY, "false");
      icebergProps.put(IcebergFormatLifecyclePlugin.AUTO_CREATE_TAGS_ENABLED_KEY, "false");
      icebergProps.put(IcebergFormatLifecyclePlugin.SYNC_HIVE_TABLES_ENABLED_KEY, "false");
      PLUGIN_MANAGER =
          new FormatLifecyclePluginManager(
              Collections.<FormatLifecyclePlugin>singletonList(new IcebergFormatLifecyclePlugin()),
              Collections.singletonList(
                  new PluginConfiguration(
                      IcebergFormatLifecyclePlugin.PLUGIN_NAME, true, 100, icebergProps)));
      PLUGIN_MANAGER.initialize(configurations, ENGINE_MANAGER);
      runtimeFactory.initializeLifecyclePlugins(PLUGIN_MANAGER.listEnabledPlugins());
      TABLE_SERVICE =
          new DefaultTableService(
              new Configurations(), CATALOG_MANAGER, runtimeFactory, null, null, PLUGIN_MANAGER);
      OPTIMIZING_SERVICE =
          new DefaultOptimizingService(
              configurations,
              CATALOG_MANAGER,
              OPTIMIZER_MANAGER,
              TABLE_SERVICE,
              null,
              null,
              PLUGIN_MANAGER,
              ENGINE_MANAGER,
              null);

      TABLE_SERVICE.addHandlerChain(OPTIMIZING_SERVICE.getTableRuntimeHandler());
      TABLE_SERVICE.initialize();
      ResourceGroup group = defaultResourceGroup();
      try {
        OPTIMIZER_MANAGER.createResourceGroup(group);
      } catch (Throwable ignored) {
      }
      try {
        OPTIMIZING_SERVICE.createResourceGroup(group);
      } catch (Throwable ignored) {
      }
    } catch (Throwable throwable) {
      Assert.fail(throwable.getMessage());
    }
  }

  @AfterClass
  public static void disposeTableService() {
    if (TABLE_SERVICE != null) {
      TABLE_SERVICE.dispose();
    }
    if (OPTIMIZING_SERVICE != null) {
      OPTIMIZING_SERVICE.dispose();
    }
    if (PLUGIN_MANAGER != null) {
      PLUGIN_MANAGER.close();
      PLUGIN_MANAGER = null;
    }
    if (ENGINE_MANAGER != null) {
      ENGINE_MANAGER.close();
      ENGINE_MANAGER = null;
    }
    MetricManager.dispose();
    EventsManager.dispose();
  }

  protected DefaultTableService tableService() {
    return TABLE_SERVICE;
  }

  protected DefaultTableRuntime getDefaultTableRuntime(long tableId) {
    return (DefaultTableRuntime) tableService().getRuntime(tableId);
  }

  protected DefaultOptimizingService optimizingService() {
    return OPTIMIZING_SERVICE;
  }

  protected static ResourceGroup defaultResourceGroup() {
    return new ResourceGroup.Builder("default", "local").build();
  }
}
