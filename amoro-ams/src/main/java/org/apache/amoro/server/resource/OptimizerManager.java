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

package org.apache.amoro.server.resource;

import org.apache.amoro.resource.Resource;
import org.apache.amoro.resource.ResourceContainer;
import org.apache.amoro.resource.ResourceManager;
import org.apache.amoro.server.manager.AbstractOptimizerContainer;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.ToLongFunction;

public interface OptimizerManager extends ResourceManager {
  List<OptimizerInstance> listOptimizers();

  List<OptimizerInstance> listOptimizers(String groupName);

  void deleteOptimizerAndResource(String groupName, String resourceId);

  default AbstractOptimizerContainer optimizerContainer(String name) {
    ResourceContainer container = Containers.get(name);
    Preconditions.checkState(
        container instanceof AbstractOptimizerContainer,
        "Resource container %s cannot manage optimizers",
        name);
    return (AbstractOptimizerContainer) container;
  }

  default void requestOptimizerResource(Resource resource) {
    new TwoPhaseResourceManager()
        .requestResource(
            resource,
            System.currentTimeMillis(),
            TwoPhaseResourceManager.DEFAULT_PROVISION_TIMEOUT_MS,
            requested ->
                optimizerContainer(requested.getContainerName()).requestResource(requested));
  }

  default void releaseOptimizerResource(String resourceId) {
    new TwoPhaseResourceManager()
        .releaseResource(resourceId, this::optimizerContainer, this::evictOptimizerTokens);
  }

  default void bindOptimizerRuntime(
      Consumer<String> evictor, ToLongFunction<String> localTouchTime) {}

  default void evictOptimizerTokens(List<String> tokens) {}

  boolean canDeleteResourceGroup(String name);
}
