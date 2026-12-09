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

import org.apache.amoro.Constants;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.exception.ForbiddenException;
import org.apache.amoro.exception.ObjectNotExistsException;
import org.apache.amoro.exception.PluginRetryAuthException;
import org.apache.amoro.resource.Resource;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.manager.AbstractOptimizerContainer;
import org.apache.amoro.server.manager.LocalOptimizerContainer;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.OptimizerMapper;
import org.apache.amoro.server.persistence.mapper.ResourceMapper;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/** Persists resource intent before provisioning and serializes authentication with release. */
public final class TwoPhaseResourceManager extends PersistentBase {
  private static final Logger LOG = LoggerFactory.getLogger(TwoPhaseResourceManager.class);
  public static final long DEFAULT_PROVISION_TIMEOUT_MS = TimeUnit.MINUTES.toMillis(5);

  public void requestResource(
      Resource resource, long now, long provisionTimeoutMs, Consumer<Resource> requester) {
    Preconditions.checkArgument(provisionTimeoutMs > 0, "Provisioning timeout must be positive");
    long deadline = Math.addExact(now, provisionTimeoutMs);
    doAs(ResourceMapper.class, mapper -> mapper.insertProvisioningResource(resource, deadline));
    AtomicReference<RuntimeException> requestFailure = new AtomicReference<>();
    doAs(
        ResourceMapper.class,
        mapper -> {
          ManagedResource row = mapper.lockManagedResource(resource.getResourceId());
          Preconditions.checkState(
              row != null && row.getResourceStatus() == ResourceStatus.PROVISIONING,
              "Resource %s is no longer provisioning",
              resource.getResourceId());
          try {
            requester.accept(resource);
          } catch (RuntimeException e) {
            mapper.updateResourceStatus(
                resource.getResourceId(), ResourceStatus.PROVISIONING, ResourceStatus.RELEASED);
            mapper.deleteResource(resource.getResourceId());
            requestFailure.set(e);
            return;
          }
          mapper.updateProvisionedResource(resource);
        });
    if (requestFailure.get() != null) {
      throw requestFailure.get();
    }
  }

  public int countEffectiveProvisioningThreads(String groupName, long now) {
    return getAs(ResourceMapper.class, mapper -> mapper.selectProvisioningResources(groupName))
        .stream()
        .filter(resource -> resource.getProvisionDeadlineTs() > now)
        .mapToInt(Resource::getThreadCount)
        .sum();
  }

  public int countEffectiveResourceThreads(String groupName, long now) {
    return getAs(
        ResourceMapper.class, mapper -> mapper.countEffectiveResourceThreads(groupName, now));
  }

  /** Creates the optimizer row in the same transaction that confirms its resource. */
  public void authenticate(OptimizerInstance optimizer) {
    authenticate(optimizer, System::currentTimeMillis);
  }

  public void authenticate(OptimizerInstance optimizer, long now) {
    authenticate(optimizer, () -> now);
  }

  private void authenticate(OptimizerInstance optimizer, LongSupplier currentTime) {
    doAs(
        ResourceMapper.class,
        mapper -> {
          boolean isExternal =
              Constants.EXTERNAL_RESOURCE_CONTAINER.equals(optimizer.getContainerName());
          String id = optimizer.getResourceId();
          ManagedResource resource =
              (id != null && !id.isEmpty()) ? mapper.lockManagedResource(id) : null;
          if (resource != null
              && !Objects.equals(resource.getGroupName(), optimizer.getGroupName())) {
            throw new ForbiddenException("Unknown optimizer resource " + id);
          }
          if (isExternal) {
            ResourceGroup persistedGroup = mapper.selectResourceGroup(optimizer.getGroupName());
            if (persistedGroup != null
                && !Constants.EXTERNAL_RESOURCE_CONTAINER.equals(persistedGroup.getContainer())) {
              throw new PluginRetryAuthException(
                  "Optimizer group container is stale: " + optimizer.getGroupName());
            }
          }
          if (resource != null
              || (!isExternal
                  && id != null
                  && !id.isEmpty()
                  && optimizer.getProperties() != null
                  && optimizer.getProperties().containsKey(OptimizerProperties.RESOURCE_ID))) {
            authenticateResource(mapper, optimizer, resource, currentTime.getAsLong());
          }
          doAs(OptimizerMapper.class, optimizers -> optimizers.insertOptimizer(optimizer));
        });
  }

  private void authenticateResource(
      ResourceMapper mapper, OptimizerInstance optimizer, ManagedResource resource, long now) {
    String id = optimizer.getResourceId();
    if (resource == null) {
      throw new PluginRetryAuthException("Optimizer resource is unavailable: " + id);
    }
    if (!Objects.equals(resource.getGroupName(), optimizer.getGroupName())
        || !Objects.equals(resource.getContainerName(), optimizer.getContainerName())) {
      throw new ForbiddenException("Unknown optimizer resource " + id);
    }
    ResourceStatus status = resource.getResourceStatus();
    Long deadline = resource.getProvisionDeadlineTs();
    if (status == ResourceStatus.PROVISIONING && deadline != null && deadline > now) {
      mapper.authenticateProvisioningResource(id);
    } else if (status != ResourceStatus.AUTHENTICATED) {
      throw new ForbiddenException("Optimizer resource cannot authenticate: " + id);
    }
  }

  public void releaseResource(
      String resourceId,
      Function<String, AbstractOptimizerContainer> containerLookup,
      Consumer<List<String>> tokenEvictor) {
    release(
        resourceId,
        null,
        resource -> releaseContainerResource(resource, containerLookup),
        tokenEvictor);
  }

  public void reapExpiredProvisioningResources(long now, Consumer<Resource> releaser) {
    reapExpiredProvisioningResources(now, releaser, ignored -> {});
  }

  public void reapExpiredProvisioningResources(
      long now, Consumer<Resource> releaser, Consumer<List<String>> tokenEvictor) {
    reapExpired(now, releaser, tokenEvictor);
  }

  public void reapExpiredContainerResources(
      long now,
      Function<String, AbstractOptimizerContainer> containerLookup,
      Consumer<List<String>> tokenEvictor) {
    reapExpired(now, resource -> releaseContainerResource(resource, containerLookup), tokenEvictor);
  }

  private void releaseContainerResource(
      ManagedResource resource, Function<String, AbstractOptimizerContainer> containerLookup) {
    AbstractOptimizerContainer container = containerLookup.apply(resource.getContainerName());
    // Authentication clears the deadline. A draining row with a deadline never authenticated.
    if (container instanceof LocalOptimizerContainer
        && resource.getProvisionDeadlineTs() != null
        && StringUtils.isBlank(resource.getProperties().get(Resource.PROPERTY_JOB_ID))) {
      LOG.warn(
          "Local optimizer resource {} has no recorded job ID to stop", resource.getResourceId());
      return;
    }
    container.releaseResource(resource);
  }

  private void reapExpired(
      long now, Consumer<? super ManagedResource> releaser, Consumer<List<String>> tokenEvictor) {
    List<ManagedResource> expired =
        new ArrayList<>(
            getAs(ResourceMapper.class, mapper -> mapper.selectExpiredProvisioningResources(now)));
    expired.addAll(getAs(ResourceMapper.class, ResourceMapper::selectDrainingResources));
    for (ManagedResource resource : expired) {
      try {
        release(resource.getResourceId(), now, releaser, tokenEvictor);
      } catch (RuntimeException e) {
        LOG.warn("Failed to release resource {}", resource.getResourceId(), e);
      }
    }
  }

  private void release(
      String resourceId,
      Long expiryCutoff,
      Consumer<? super ManagedResource> releaser,
      Consumer<List<String>> tokenEvictor) {
    // Capture the claimed resource's group/container so eviction and deletion never touch
    // unrelated instances (for example, external optimizers) sharing the same resourceId.
    AtomicReference<ManagedResource> claimedResource = new AtomicReference<>();
    // Publish DRAINING so no new token can appear once release has started.
    long claimed =
        updateAs(
            ResourceMapper.class,
            mapper -> {
              ManagedResource resource = mapper.lockManagedResource(resourceId);
              if (resource == null) {
                if (expiryCutoff == null) {
                  throw new ObjectNotExistsException("Optimizer resource " + resourceId);
                }
                return 0;
              }
              claimedResource.set(resource);
              ResourceStatus status = resource.getResourceStatus();
              if (status == ResourceStatus.DRAINING) {
                return 1;
              }
              if (expiryCutoff != null
                  && (status != ResourceStatus.PROVISIONING
                      || resource.getProvisionDeadlineTs() > expiryCutoff)) {
                return 0;
              }
              // Preserve registration metadata even if the optimizer expires during release.
              List<OptimizerInstance> instances =
                  ownedInstances(resourceId, resource.getGroupName(), resource.getContainerName());
              if (!instances.isEmpty()) {
                instances.stream()
                    .map(OptimizerInstance::getProperties)
                    .filter(Objects::nonNull)
                    .forEach(resource.getProperties()::putAll);
                mapper.updateProvisionedResource(resource);
              }
              return mapper.updateResourceStatus(resourceId, status, ResourceStatus.DRAINING);
            });
    if (claimed == 0) {
      return;
    }

    ManagedResource owner = claimedResource.get();
    List<OptimizerInstance> instances =
        ownedInstances(resourceId, owner.getGroupName(), owner.getContainerName());
    tokenEvictor.accept(
        instances.stream().map(OptimizerInstance::getToken).collect(Collectors.toList()));
    doAs(
        ResourceMapper.class,
        mapper -> {
          ManagedResource resource = mapper.lockManagedResource(resourceId);
          if (resource == null || resource.getResourceStatus() != ResourceStatus.DRAINING) {
            return;
          }

          releaser.accept(resource);
          doAs(
              OptimizerMapper.class,
              optimizers ->
                  instances.forEach(instance -> optimizers.deleteOptimizer(instance.getToken())));
          mapper.updateResourceStatus(resourceId, ResourceStatus.DRAINING, ResourceStatus.RELEASED);
          mapper.deleteResource(resourceId);
        });
  }

  private List<OptimizerInstance> ownedInstances(
      String resourceId, String groupName, String containerName) {
    return getAs(OptimizerMapper.class, optimizers -> optimizers.selectByResourceId(resourceId))
        .stream()
        .filter(
            instance ->
                Objects.equals(instance.getGroupName(), groupName)
                    && Objects.equals(instance.getContainerName(), containerName))
        .collect(Collectors.toList());
  }

  /** Mapper projection for the AMS lifecycle columns. */
  public static final class ManagedResource extends Resource {
    private ResourceStatus resourceStatus;
    private Long provisionDeadlineTs;

    public ResourceStatus getResourceStatus() {
      return resourceStatus;
    }

    public Long getProvisionDeadlineTs() {
      return provisionDeadlineTs;
    }
  }
}
