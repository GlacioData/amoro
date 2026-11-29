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

import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.resource.InternalResourceContainer;
import org.apache.amoro.resource.Resource;
import org.apache.amoro.resource.ResourceStatus;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.utils.PropertyUtil;
import org.apache.commons.lang3.StringUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public abstract class AbstractOptimizerContainer implements InternalResourceContainer {
  private String containerName;
  private Map<String, String> containerProperties;

  protected String amsHome;
  protected String amsOptimizingUrl;

  @Override
  public String name() {
    return containerName;
  }

  @Override
  public void init(String name, Map<String, String> containerProperties) {
    this.containerName = name;
    this.containerProperties = containerProperties;
    this.amsHome = containerProperties.get(OptimizerProperties.AMS_HOME);
    this.amsOptimizingUrl = containerProperties.get(OptimizerProperties.AMS_OPTIMIZER_URI);
    Preconditions.checkNotNull(
        this.amsHome, "Container Property: %s is required", OptimizerProperties.AMS_HOME);
    Preconditions.checkNotNull(
        this.amsOptimizingUrl,
        "Container Property: %s is required",
        OptimizerProperties.AMS_OPTIMIZER_URI);
  }

  @Override
  public void requestResource(Resource resource) {
    Map<String, String> startupStats = doScaleOut(resource);
    resource.getProperties().putAll(startupStats);
  }

  protected abstract Map<String, String> doScaleOut(Resource resource);

  protected String getOptimizingUri(Map<String, String> resourceProperties) {
    String optimizingUrl =
        resourceProperties.getOrDefault(OptimizerProperties.AMS_OPTIMIZER_URI, null);
    if (StringUtils.isNotEmpty(optimizingUrl)) {
      return optimizingUrl;
    }
    return amsOptimizingUrl;
  }

  public Map<String, String> getContainerProperties() {
    return containerProperties;
  }

  protected String buildOptimizerStartupArgsString(Resource resource) {
    return buildOptimizerStartupArgs(resource).stream()
        .map(AbstractOptimizerContainer::quoteShellArgument)
        .collect(Collectors.joining(" ", " ", ""));
  }

  protected List<String> buildOptimizerStartupArgs(Resource resource) {
    Map<String, String> properties = resource.getProperties();
    List<String> args = new ArrayList<>();
    args.add("-a");
    args.add(getOptimizingUri(properties));
    args.add("-p");
    args.add(String.valueOf(resource.getThreadCount()));
    args.add("-g");
    args.add(resource.getGroupName());
    addConfiguredArgument(
        args, properties, OptimizerProperties.OPTIMIZER_HEART_BEAT_INTERVAL, "-hb");
    addConfiguredArgument(
        args, properties, OptimizerProperties.OPTIMIZER_SHUTDOWN_TIMEOUT_MS, "-st");

    boolean extendDiskStorage =
        PropertyUtil.propertyAsBoolean(
            properties,
            OptimizerProperties.OPTIMIZER_EXTEND_DISK_STORAGE,
            OptimizerProperties.OPTIMIZER_EXTEND_DISK_STORAGE_DEFAULT);
    String diskStoragePath =
        extendDiskStorage
            ? resource.getRequiredProperty(OptimizerProperties.OPTIMIZER_DISK_STORAGE_PATH)
            : properties.get(OptimizerProperties.OPTIMIZER_DISK_STORAGE_PATH);
    if (extendDiskStorage) {
      args.add("-eds");
    }
    if (extendDiskStorage || StringUtils.isNotBlank(diskStoragePath)) {
      args.add("-dsp");
      args.add(diskStoragePath);
    }
    if (extendDiskStorage) {
      addConfiguredArgument(
          args, properties, OptimizerProperties.OPTIMIZER_MEMORY_STORAGE_SIZE, "-msz");
    }

    if (PropertyUtil.propertyAsBoolean(
        properties,
        OptimizerProperties.OPTIMIZER_CACHE_ENABLED,
        OptimizerProperties.OPTIMIZER_CACHE_ENABLED_DEFAULT)) {
      args.add("-ce");
      addConfiguredArgument(
          args, properties, OptimizerProperties.OPTIMIZER_CACHE_MAX_TOTAL_SIZE, "-cmts");
      addConfiguredArgument(
          args, properties, OptimizerProperties.OPTIMIZER_CACHE_MAX_ENTRY_SIZE, "-cmes");
      addConfiguredArgument(args, properties, OptimizerProperties.OPTIMIZER_CACHE_TIMEOUT, "-ct");
    }
    if (StringUtils.isNotEmpty(resource.getResourceId())) {
      args.add("-id");
      args.add(resource.getResourceId());
    }
    if (containerProperties != null
        && "true"
            .equalsIgnoreCase(
                containerProperties.get(OptimizerProperties.OPTIMIZER_MASTER_SLAVE_MODE_ENABLED))) {
      args.add("-msm");
    }
    return args;
  }

  private static void addConfiguredArgument(
      List<String> args, Map<String, String> properties, String key, String flag) {
    if (properties.containsKey(key)) {
      args.add(flag);
      args.add(String.valueOf(properties.get(key)));
    }
  }

  private static String quoteShellArgument(String argument) {
    String value = String.valueOf(argument);
    if (value.matches("[A-Za-z0-9_/:.,=@%+-]+")) {
      return value;
    }
    return "'" + value.replace("'", "'\"'\"'") + "'";
  }

  protected List<String> exportSystemProperties() throws IOException {
    List<String> cmds = new ArrayList<>();
    if (containerProperties != null) {
      for (Map.Entry<String, String> entry : containerProperties.entrySet()) {
        if (entry.getKey().startsWith(OptimizerProperties.EXPORT_PROPERTY_PREFIX)) {
          String exportPropertyName =
              entry.getKey().substring(OptimizerProperties.EXPORT_PROPERTY_PREFIX.length());
          String exportValue = entry.getValue();
          cmds.add(String.format("export %s=%s", exportPropertyName, exportValue));
        }
      }
    }
    return cmds;
  }

  @Override
  public ResourceStatus getStatus(String resourceId) {
    return null;
  }
}
