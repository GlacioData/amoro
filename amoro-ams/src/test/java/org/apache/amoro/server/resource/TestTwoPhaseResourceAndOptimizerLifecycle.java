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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.javalin.http.Context;
import org.apache.amoro.Constants;
import org.apache.amoro.OptimizerProperties;
import org.apache.amoro.api.OptimizerRegisterInfo;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.exception.ForbiddenException;
import org.apache.amoro.exception.ObjectNotExistsException;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.PluginRetryAuthException;
import org.apache.amoro.resource.Resource;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.resource.ResourceType;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.DefaultOptimizingService;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.dashboard.controller.OptimizerController;
import org.apache.amoro.server.manager.AbstractOptimizerContainer;
import org.apache.amoro.server.manager.LocalOptimizerContainer;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.mapper.OptimizerMapper;
import org.apache.amoro.server.persistence.mapper.ResourceMapper;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.amoro.server.table.TableService;
import org.apache.ibatis.executor.Executor;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.PreparedStatement;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class TestTwoPhaseResourceAndOptimizerLifecycle extends PersistentBase {
  private static final Database DATABASE = new Database();
  private static final ThreadLocal<List<String>> WRITES = new ThreadLocal<>();
  private static final ThreadLocal<Boolean> FAIL_NEXT_BATCH = new ThreadLocal<>();
  private static final String GROUP = "pr05-group";
  private static final String CONTAINER = "mock-container";
  private final TwoPhaseResourceManager lifecycle = new TwoPhaseResourceManager();

  @BeforeAll
  static void observeMapperWrites() {
    SqlSessionFactoryProvider.getInstance()
        .get()
        .getConfiguration()
        .addInterceptor(new WriteProbe());
  }

  @AfterEach
  void clearDatabase() {
    WRITES.remove();
    FAIL_NEXT_BATCH.remove();
    DATABASE.clear();
  }

  @Test
  void externalContainerOptimizerWithResourceIdAuthenticatesWithoutResourceRow() throws Exception {
    String customResourceId = "external-custom-id";
    OptimizerInstance external =
        new OptimizerInstance(
            registration(customResourceId), Constants.EXTERNAL_RESOURCE_CONTAINER);
    assertNull(status(customResourceId));

    lifecycle.authenticate(external, System.currentTimeMillis());

    assertNull(status(customResourceId));
    List<OptimizerInstance> persisted = optimizers(customResourceId);
    assertEquals(1, persisted.size());
    assertEquals(external.getToken(), persisted.get(0).getToken());
    assertEquals(Constants.EXTERNAL_RESOURCE_CONTAINER, persisted.get(0).getContainerName());

    DefaultOptimizingService service = service();
    try {
      String externalGroup = "external-group";
      service.createResourceGroup(new ResourceGroup.Builder(externalGroup).build());
      OptimizerRegisterInfo info = registration("external-service-id").setGroupName(externalGroup);
      String token = service.authenticate(info);
      assertNotNull(token);
      service.touch(token);
    } finally {
      service.dispose();
    }
  }

  @Test
  void managedContainerOptimizerWithResourceIdPropertyStillRequiresResourceRow() {
    String missingResourceId = "missing-managed-id";
    OptimizerInstance managed = optimizer(missingResourceId);
    assertNull(status(missingResourceId));

    assertThrows(
        PluginRetryAuthException.class,
        () -> lifecycle.authenticate(managed, System.currentTimeMillis()));
    assertTrue(optimizers(missingResourceId).isEmpty());
  }

  @Test
  void externalOptimizerWithCollidingManagedResourceIdIsRejected() {
    long now = System.currentTimeMillis();
    String externalGroup = "external-group";
    doAs(
        ResourceMapper.class,
        mapper -> {
          mapper.insertResourceGroup(new ResourceGroup.Builder(GROUP, CONTAINER).build());
          mapper.insertResourceGroup(new ResourceGroup.Builder(externalGroup).build());
        });
    Resource managed = resource(2);
    lifecycle.requestResource(managed, now, 1000, ignored -> {});
    assertEquals(ResourceStatus.PROVISIONING, status(managed.getResourceId()));

    OptimizerRegisterInfo collidingInfo =
        registration(managed.getResourceId()).setGroupName(externalGroup);
    OptimizerInstance external =
        new OptimizerInstance(collidingInfo, Constants.EXTERNAL_RESOURCE_CONTAINER);

    assertThrows(ForbiddenException.class, () -> lifecycle.authenticate(external, now));
    assertEquals(ResourceStatus.PROVISIONING, status(managed.getResourceId()));
    assertTrue(optimizers(managed.getResourceId()).isEmpty());
  }

  @Test
  void releasingManagedResourceDoesNotTouchExternalOptimizerWithSameResourceId() {
    long now = System.currentTimeMillis();
    String externalGroup = "external-group";
    doAs(
        ResourceMapper.class,
        mapper -> {
          mapper.insertResourceGroup(new ResourceGroup.Builder(GROUP, CONTAINER).build());
          mapper.insertResourceGroup(new ResourceGroup.Builder(externalGroup).build());
        });

    Resource managed = resource(2);
    String sharedId = managed.getResourceId();
    Map<String, String> externalProps = new HashMap<>();
    externalProps.put(OptimizerProperties.RESOURCE_ID, sharedId);
    externalProps.put("external-prop", "external-value");
    OptimizerRegisterInfo externalInfo =
        registration(sharedId).setGroupName(externalGroup).setProperties(externalProps);
    OptimizerInstance external =
        new OptimizerInstance(externalInfo, Constants.EXTERNAL_RESOURCE_CONTAINER);
    lifecycle.authenticate(external, now);

    lifecycle.requestResource(managed, now, 1000, ignored -> {});
    OptimizerInstance managedOptimizer = optimizer(sharedId);
    lifecycle.authenticate(managedOptimizer, now);
    assertEquals(2, optimizers(sharedId).size());

    AbstractOptimizerContainer container = mock(AbstractOptimizerContainer.class);
    AtomicReference<Resource> releasedResource = new AtomicReference<>();
    doAnswer(
            call -> {
              releasedResource.set(call.getArgument(0));
              return null;
            })
        .when(container)
        .releaseResource(any(Resource.class));
    List<String> evictedTokens = new ArrayList<>();

    lifecycle.releaseResource(sharedId, ignored -> container, evictedTokens::addAll);

    assertNull(status(sharedId));
    assertEquals(Collections.singletonList(managedOptimizer.getToken()), evictedTokens);
    List<OptimizerInstance> remaining = optimizers(sharedId);
    assertEquals(1, remaining.size());
    assertEquals(external.getToken(), remaining.get(0).getToken());
    assertNotNull(releasedResource.get());
    assertFalse(releasedResource.get().getProperties().containsKey("external-prop"));
  }

  @Test
  void staleExternalGroupCacheRetriesUntilRefreshedToManagedContainer() {
    long now = System.currentTimeMillis();
    doAs(
        ResourceMapper.class,
        mapper -> mapper.insertResourceGroup(new ResourceGroup.Builder(GROUP, CONTAINER).build()));
    Resource managed = resource(2);
    lifecycle.requestResource(managed, now, 1000, ignored -> {});

    OptimizerInstance externalStale =
        new OptimizerInstance(
            registration(managed.getResourceId()), Constants.EXTERNAL_RESOURCE_CONTAINER);
    assertThrows(PluginRetryAuthException.class, () -> lifecycle.authenticate(externalStale, now));
    OptimizerInstance externalStaleWithoutId =
        new OptimizerInstance(registration(null), Constants.EXTERNAL_RESOURCE_CONTAINER);
    assertThrows(
        PluginRetryAuthException.class, () -> lifecycle.authenticate(externalStaleWithoutId, now));
    assertEquals(ResourceStatus.PROVISIONING, status(managed.getResourceId()));
    assertTrue(optimizers(managed.getResourceId()).isEmpty());

    OptimizerInstance refreshed = optimizer(managed.getResourceId());
    lifecycle.authenticate(refreshed, now);
    assertEquals(ResourceStatus.AUTHENTICATED, status(managed.getResourceId()));
    List<OptimizerInstance> persisted = optimizers(managed.getResourceId());
    assertEquals(1, persisted.size());
    assertEquals(refreshed.getToken(), persisted.get(0).getToken());
  }

  @Test
  void staleExternalGroupRejectsCrossGroupResourceIdCollisionWithForbidden() {
    long now = System.currentTimeMillis();
    String groupA = "stale-group-a";
    doAs(
        ResourceMapper.class,
        mapper -> {
          mapper.insertResourceGroup(new ResourceGroup.Builder(groupA, CONTAINER).build());
          mapper.insertResourceGroup(new ResourceGroup.Builder(GROUP, CONTAINER).build());
        });
    Resource resB = resource(2);
    lifecycle.requestResource(resB, now, 1000, ignored -> {});

    OptimizerInstance staleCrossGroup =
        new OptimizerInstance(
            registration(resB.getResourceId()).setGroupName(groupA),
            Constants.EXTERNAL_RESOURCE_CONTAINER);

    assertThrows(ForbiddenException.class, () -> lifecycle.authenticate(staleCrossGroup, now));
    assertEquals(ResourceStatus.PROVISIONING, status(resB.getResourceId()));
    assertTrue(optimizers(resB.getResourceId()).isEmpty());
  }

  @Test
  void provisioningIsVisibleBeforeRequestAndAuthenticationConsumesIt() {
    long now = System.currentTimeMillis();
    Resource resource = resource(4);
    lifecycle.requestResource(
        resource,
        now,
        1000,
        requested -> {
          assertEquals(ResourceStatus.PROVISIONING, status(requested.getResourceId()));
          requested.getProperties().put("job-id", "external-42");
        });
    assertEquals(4, lifecycle.countEffectiveProvisioningThreads(GROUP, now));
    assertEquals(4, lifecycle.countEffectiveResourceThreads(GROUP, now));
    assertEquals(0, lifecycle.countEffectiveProvisioningThreads(GROUP, now + 1000));
    assertEquals(
        "external-42",
        getAs(ResourceMapper.class, mapper -> mapper.selectResource(resource.getResourceId()))
            .getProperties()
            .get("job-id"));

    OptimizerInstance optimizer = optimizer(resource.getResourceId());
    lifecycle.authenticate(optimizer, now);
    assertEquals(ResourceStatus.AUTHENTICATED, status(resource.getResourceId()));
    assertEquals(0, lifecycle.countEffectiveProvisioningThreads(GROUP, now));
    assertEquals(1, lifecycle.countEffectiveResourceThreads(GROUP, now));
    assertEquals(optimizer.getToken(), optimizers(resource.getResourceId()).get(0).getToken());
  }

  @Test
  void failedRequestsAreCleanedAndExpiredResourcesNeverAuthenticate() {
    long now = System.currentTimeMillis();
    Resource failed = resource(1);
    assertThrows(
        IllegalStateException.class,
        () ->
            lifecycle.requestResource(
                failed,
                now,
                1000,
                requested -> {
                  throw new IllegalStateException("injected container failure");
                }));
    assertNull(status(failed.getResourceId()));

    Resource expired = resource(2);
    lifecycle.requestResource(expired, now, 1000, ignored -> {});
    assertThrows(
        ForbiddenException.class,
        () -> lifecycle.authenticate(optimizer(expired.getResourceId()), now + 1000));
    AtomicInteger releases = new AtomicInteger();
    lifecycle.reapExpiredProvisioningResources(now + 999, ignored -> releases.incrementAndGet());
    assertEquals(0, releases.get());
    lifecycle.reapExpiredProvisioningResources(
        now + 1000,
        released -> {
          assertEquals(expired.getResourceId(), released.getResourceId());
          releases.incrementAndGet();
        });
    assertEquals(1, releases.get());
    assertNull(status(expired.getResourceId()));
  }

  @Test
  void controllerReleasesAProvisioningResourceWithoutOptimizerRows() {
    Resource resource = resource(2);
    lifecycle.requestResource(resource, System.currentTimeMillis(), 1000, ignored -> {});
    assertTrue(optimizers(resource.getResourceId()).isEmpty());
    AbstractOptimizerContainer container = mock(AbstractOptimizerContainer.class);
    OptimizerManager manager =
        new DefaultOptimizerManager(new Configurations(), mock(CatalogManager.class)) {
          @Override
          public AbstractOptimizerContainer optimizerContainer(String name) {
            assertEquals(CONTAINER, name);
            return container;
          }
        };
    Context context = mock(Context.class);
    when(context.pathParam("jobId")).thenReturn(resource.getResourceId());

    new OptimizerController(manager).releaseOptimizer(context);

    verify(container).releaseResource(any(Resource.class));
    verify(context).json(any());
    assertNull(status(resource.getResourceId()));
    assertThrows(
        ObjectNotExistsException.class,
        () -> new OptimizerController(manager).releaseOptimizer(context));
  }

  @Test
  void releasesAResourceWithTheJobIdLoadedFromTheDatabase() {
    Resource resource = resource(2);
    lifecycle.requestResource(
        resource,
        System.currentTimeMillis(),
        1000,
        requested -> requested.getProperties().put(Resource.PROPERTY_JOB_ID, "1234"));
    TwoPhaseResourceManager.ManagedResource loaded =
        getAs(ResourceMapper.class, mapper -> mapper.lockManagedResource(resource.getResourceId()));
    assertEquals("1234", loaded.getRequiredProperty(Resource.PROPERTY_JOB_ID));

    LocalOptimizerContainer container = mock(LocalOptimizerContainer.class);
    doAnswer(
            call -> {
              Resource released = call.getArgument(0);
              assertEquals("1234", released.getRequiredProperty(Resource.PROPERTY_JOB_ID));
              return null;
            })
        .when(container)
        .releaseResource(any(Resource.class));
    lifecycle.releaseResource(resource.getResourceId(), ignored -> container, ignored -> {});
    verify(container).releaseResource(any(Resource.class));
    assertNull(status(resource.getResourceId()));
  }

  @Test
  void releasesProvisioningResourcesWithNullOrEmptyPropertiesAndNoLocalJobId() throws Exception {
    long now = System.currentTimeMillis();
    Resource direct = resource(1);
    Resource expired = resource(1);
    lifecycle.requestResource(direct, now, 1000, ignored -> {});
    lifecycle.requestResource(expired, now, 1000, ignored -> {});
    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true);
        PreparedStatement update =
            session
                .getConnection()
                .prepareStatement("UPDATE resource SET properties = ? WHERE resource_id = ?")) {
      update.setNull(1, Types.CLOB);
      update.setString(2, direct.getResourceId());
      assertEquals(1, update.executeUpdate());
      update.setString(1, "");
      update.setString(2, expired.getResourceId());
      assertEquals(1, update.executeUpdate());
    }
    assertTrue(
        getAs(ResourceMapper.class, mapper -> mapper.lockManagedResource(direct.getResourceId()))
            .getProperties()
            .isEmpty());
    assertTrue(
        getAs(ResourceMapper.class, mapper -> mapper.lockManagedResource(expired.getResourceId()))
            .getProperties()
            .isEmpty());
    LocalOptimizerContainer container = mock(LocalOptimizerContainer.class);
    doAnswer(
            call -> {
              Resource released = call.getArgument(0);
              released.getRequiredProperty(Resource.PROPERTY_JOB_ID);
              return null;
            })
        .when(container)
        .releaseResource(any(Resource.class));
    lifecycle.releaseResource(direct.getResourceId(), ignored -> container, ignored -> {});
    lifecycle.reapExpiredContainerResources(now + 1000, ignored -> container, ignored -> {});
    assertNull(status(direct.getResourceId()));
    assertNull(status(expired.getResourceId()));
    verify(container, never()).releaseResource(any(Resource.class));
  }

  @Test
  void controllerReleaseEvictsTheLiveAuthenticatedTokenAndItsTasks() throws Exception {
    Resource resource = resource(2);
    lifecycle.requestResource(resource, System.currentTimeMillis(), 10_000, ignored -> {});
    AbstractOptimizerContainer container = mock(AbstractOptimizerContainer.class);
    Configurations config = new Configurations();
    CatalogManager catalog = mock(CatalogManager.class);
    OptimizerManager manager =
        new DefaultOptimizerManager(config, catalog) {
          @Override
          public AbstractOptimizerContainer optimizerContainer(String name) {
            return container;
          }
        };
    DefaultOptimizingService service =
        new DefaultOptimizingService(
            config,
            catalog,
            manager,
            mock(TableService.class),
            null,
            null,
            Collections.emptyList());
    try {
      service.createResourceGroup(new ResourceGroup.Builder(GROUP, CONTAINER).build());
      OptimizingGroupCoordinator coordinator = mockCoordinator(service);
      String token = service.authenticate(registration(resource.getResourceId()));
      assertEquals(ResourceStatus.AUTHENTICATED, status(resource.getResourceId()));
      service.touch(token);

      Context context = mock(Context.class);
      when(context.pathParam("jobId")).thenReturn(resource.getResourceId());
      new OptimizerController(manager).releaseOptimizer(context);

      assertNull(status(resource.getResourceId()));
      assertTrue(optimizers(resource.getResourceId()).isEmpty());
      assertThrows(PluginRetryAuthException.class, () -> service.touch(token));
      verify(coordinator).evict(anyLong(), eq(token));
      verify(container).releaseResource(any(Resource.class));
    } finally {
      service.dispose();
    }
  }

  @Test
  void releaseFailureLeavesResourceDrainingAndReaperRetriesIt() {
    Resource resource = resource(1);
    long now = System.currentTimeMillis();
    lifecycle.requestResource(resource, now, 1000, ignored -> {});
    OptimizerInstance optimizer = optimizer(resource.getResourceId());
    lifecycle.authenticate(optimizer, now);
    AbstractOptimizerContainer container = mock(AbstractOptimizerContainer.class);
    doThrow(new IllegalStateException("injected release failure"))
        .when(container)
        .releaseResource(any(Resource.class));
    List<String> evicted = new ArrayList<>();
    assertThrows(
        PersistenceException.class,
        () ->
            lifecycle.releaseResource(
                resource.getResourceId(), ignored -> container, evicted::addAll));

    assertEquals(Collections.singletonList(optimizer.getToken()), evicted);
    assertEquals(ResourceStatus.DRAINING, status(resource.getResourceId()));
    assertThrows(
        ForbiddenException.class,
        () -> lifecycle.authenticate(optimizer(resource.getResourceId()), now));
    lifecycle.reapExpiredProvisioningResources(
        now, released -> assertEquals(resource.getResourceId(), released.getResourceId()));
    assertNull(status(resource.getResourceId()));
    assertTrue(optimizers(resource.getResourceId()).isEmpty());
  }

  @Test
  void followerRefreshesIntersectionAndPromotionReadsTheLatestTouch() throws Exception {
    DefaultOptimizingService service = service();
    try {
      OptimizerInstance registered = optimizer(null);
      insert(registered);
      Object keeper = field(service, "optimizerKeeper");
      invoke(keeper, "loadOptimizersFromDatabase");
      OptimizerInstance cached = cachedOptimizer(service, registered.getToken());

      long followerTouch = registered.getTouchTime() + 10_000;
      persistTouch(registered.getToken(), followerTouch);
      invoke(keeper, "loadOptimizersFromDatabase");
      assertSame(cached, cachedOptimizer(service, registered.getToken()));
      assertEquals(followerTouch, cached.getTouchTime());

      long leaderTouch = followerTouch + 10_000;
      persistTouch(registered.getToken(), leaderTouch);
      invoke(keeper, "onBecomeLeader");
      assertEquals(leaderTouch, cachedOptimizer(service, registered.getToken()).getTouchTime());
      service.touch(registered.getToken());
    } finally {
      service.dispose();
    }
  }

  @Test
  void oneHundredTouchesFlushOnceAndNeverRegressTheDatabaseTime() throws Exception {
    DefaultOptimizingService service = service();
    try {
      OptimizerInstance registered = optimizer(null);
      insert(registered);
      Object keeper = field(service, "optimizerKeeper");
      invoke(keeper, "loadOptimizersFromDatabase");
      List<String> writes = new ArrayList<>();
      WRITES.set(writes);
      for (int i = 0; i < 100; i++) {
        service.touch(registered.getToken());
      }
      assertTrue(writes.isEmpty());
      long latest = cachedOptimizer(service, registered.getToken()).getTouchTime();
      service.flushPendingTouchesNow();
      service.flushPendingTouchesNow();
      assertEquals(
          Collections.singletonList(OptimizerMapper.class.getName() + ".updateTouchTimes"), writes);
      assertEquals(latest, touchTime(registered.getToken()));

      service.touch(registered.getToken());
      persistTouch(registered.getToken(), latest + 10_000);
      service.flushPendingTouchesNow();
      assertEquals(latest + 10_000, touchTime(registered.getToken()));
    } finally {
      service.dispose();
    }
  }

  @Test
  void failedTouchBatchIsRetriedWithoutLosingANewerTouch() throws Exception {
    DefaultOptimizingService service = service();
    try {
      OptimizerInstance registered = optimizer(null);
      OptimizerInstance firstTouchOnly = optimizer(null);
      insert(registered);
      insert(firstTouchOnly);
      invoke(field(service, "optimizerKeeper"), "loadOptimizersFromDatabase");
      OptimizerInstance cached = cachedOptimizer(service, registered.getToken());
      OptimizerInstance firstOnly = cachedOptimizer(service, firstTouchOnly.getToken());
      long original = touchTime(registered.getToken());
      long originalFirstOnly = touchTime(firstTouchOnly.getToken());
      cached.setTouchTime(original + 1000);
      firstOnly.setTouchTime(originalFirstOnly + 1000);
      service.touch(registered.getToken());
      service.touch(firstTouchOnly.getToken());

      FAIL_NEXT_BATCH.set(true);
      assertThrows(PersistenceException.class, service::flushPendingTouchesNow);
      assertEquals(original, touchTime(registered.getToken()));
      assertEquals(originalFirstOnly, touchTime(firstTouchOnly.getToken()));

      cached.setTouchTime(original + 2000);
      service.touch(registered.getToken());
      service.flushPendingTouchesNow();
      assertEquals(cached.getTouchTime(), touchTime(registered.getToken()));
      assertEquals(firstOnly.getTouchTime(), touchTime(firstTouchOnly.getToken()));
    } finally {
      service.dispose();
    }
  }

  @Test
  void evictRevokesAuthAndTargetsTheRevokedToken() throws Exception {
    DefaultOptimizingService service = service();
    try {
      OptimizerInstance registered = optimizer(null);
      insert(registered);
      invoke(field(service, "optimizerKeeper"), "loadOptimizersFromDatabase");
      OptimizingGroupCoordinator coordinator = mockCoordinator(service);

      service.touch(registered.getToken());
      service.evictOptimizerNow(registered.getToken());
      assertThrows(PluginRetryAuthException.class, () -> service.touch(registered.getToken()));
      WRITES.set(new ArrayList<>());
      service.flushPendingTouchesNow();
      assertTrue(WRITES.get().isEmpty());
      verify(coordinator).evict(anyLong(), eq(registered.getToken()));
    } finally {
      service.dispose();
    }
  }

  @Test
  void evictionWhilePollingRequeuesTheTaskBeforeRejectingTheResponse() throws Exception {
    DefaultOptimizingService service = service();
    ExecutorService workers = Executors.newFixedThreadPool(2);
    CountDownLatch pollEntered = new CountDownLatch(1);
    CountDownLatch finishPoll = new CountDownLatch(1);
    try {
      OptimizerInstance registered = optimizer(null);
      insert(registered);
      invoke(field(service, "optimizerKeeper"), "loadOptimizersFromDatabase");
      String token = registered.getToken();
      OptimizingGroupCoordinator coordinator = mockCoordinator(service);
      CountDownLatch evictionScanned = new CountDownLatch(1);
      doAnswer(
              call -> {
                evictionScanned.countDown();
                return null;
              })
          .when(coordinator)
          .evict(anyLong(), eq(token));
      when(coordinator.pollTask(any(), eq(token), eq(0), anyLong()))
          .thenAnswer(
              call -> {
                pollEntered.countDown();
                assertTrue(finishPoll.await(5, TimeUnit.SECONDS));
                return new OptimizingTask();
              });

      Future<OptimizingTask> poll = workers.submit(() -> service.pollTask(token, 0));
      assertTrue(pollEntered.await(5, TimeUnit.SECONDS));
      Future<?> eviction = workers.submit(() -> service.evictOptimizerNow(token));
      assertTrue(evictionScanned.await(5, TimeUnit.SECONDS));
      eviction.get(5, TimeUnit.SECONDS);
      verify(coordinator).evict(anyLong(), eq(token));
      finishPoll.countDown();

      ExecutionException failure =
          assertThrows(ExecutionException.class, () -> poll.get(5, TimeUnit.SECONDS));
      assertTrue(failure.getCause() instanceof PluginRetryAuthException);
      verify(coordinator, times(2)).evict(anyLong(), eq(token));
    } finally {
      finishPoll.countDown();
      workers.shutdownNow();
      workers.awaitTermination(5, TimeUnit.SECONDS);
      service.dispose();
    }
  }

  @Test
  void deletingResourceGroupRevokesLocalTokensAndDisposesGroup() throws Exception {
    DefaultOptimizingService service = service();
    try {
      OptimizerInstance registered = optimizer(null);
      insert(registered);
      invoke(field(service, "optimizerKeeper"), "loadOptimizersFromDatabase");
      OptimizingGroupCoordinator coordinator = mockCoordinator(service);
      String token = registered.getToken();
      service.touch(token);

      service.deleteResourceGroup(GROUP);
      service.deleteResourceGroup(GROUP);

      assertThrows(PluginRetryAuthException.class, () -> service.touch(token));
      assertThrows(PluginRetryAuthException.class, () -> service.pollTask(token, 0));
      assertThrows(ObjectNotExistsException.class, () -> service.listTasks(GROUP));
      verify(coordinator).close();
    } finally {
      service.dispose();
    }
  }

  private long touchTime(String token) {
    return getAs(OptimizerMapper.class, mapper -> mapper.selectTouchTime(token)).getTime();
  }

  private void persistTouch(String token, long time) {
    doAs(
        OptimizerMapper.class,
        mapper -> mapper.updateTouchTimes(Collections.singletonMap(token, time)));
  }

  private void insert(OptimizerInstance optimizer) {
    doAs(OptimizerMapper.class, mapper -> mapper.insertOptimizer(optimizer));
  }

  private Resource resource(int threads) {
    return new Resource.Builder(CONTAINER, GROUP, ResourceType.OPTIMIZER)
        .setThreadCount(threads)
        .build();
  }

  private OptimizerInstance optimizer(String resourceId) {
    return new OptimizerInstance(registration(resourceId), CONTAINER);
  }

  private OptimizerRegisterInfo registration(String resourceId) {
    OptimizerRegisterInfo info = new OptimizerRegisterInfo();
    info.setGroupName(GROUP);
    info.setThreadCount(1);
    info.setStartTime(System.currentTimeMillis());
    info.setResourceId(resourceId);
    info.setProperties(
        resourceId == null
            ? Collections.emptyMap()
            : Collections.singletonMap(OptimizerProperties.RESOURCE_ID, resourceId));
    return info;
  }

  private List<OptimizerInstance> optimizers(String resourceId) {
    return getAs(OptimizerMapper.class, mapper -> mapper.selectByResourceId(resourceId));
  }

  private ResourceStatus status(String id) {
    TwoPhaseResourceManager.ManagedResource managed =
        getAs(ResourceMapper.class, mapper -> mapper.lockManagedResource(id));
    return managed == null ? null : managed.getResourceStatus();
  }

  private DefaultOptimizingService service() throws Exception {
    Configurations config = new Configurations();
    config.set(AmoroManagementConf.OPTIMIZER_HB_TIMEOUT, Duration.ofSeconds(2));
    CatalogManager catalog = mock(CatalogManager.class);
    DefaultOptimizingService service =
        new DefaultOptimizingService(
            config,
            catalog,
            new DefaultOptimizerManager(config, catalog),
            mock(TableService.class),
            null,
            null,
            Collections.emptyList());
    service.createResourceGroup(new ResourceGroup.Builder(GROUP, CONTAINER).build());
    return service;
  }

  private OptimizingGroupCoordinator mockCoordinator(DefaultOptimizingService service)
      throws Exception {
    OptimizingGroupCoordinator coordinator = mock(OptimizingGroupCoordinator.class);
    Object group = ((Map<?, ?>) field(service, "groups")).get(GROUP);
    Field slot = group.getClass().getDeclaredField("coordinator");
    slot.setAccessible(true);
    slot.set(group, coordinator);
    return coordinator;
  }

  private OptimizerInstance cachedOptimizer(DefaultOptimizingService service, String token)
      throws Exception {
    OptimizerInstance optimizer =
        (OptimizerInstance) ((Map<?, ?>) field(service, "authOptimizers")).get(token);
    assertNotNull(optimizer);
    return optimizer;
  }

  private Object field(Object target, String name) throws Exception {
    Field field = target.getClass().getDeclaredField(name);
    field.setAccessible(true);
    return field.get(target);
  }

  private void invoke(Object target, String name) throws Exception {
    Method method = target.getClass().getDeclaredMethod(name);
    method.setAccessible(true);
    method.invoke(target);
  }

  private static class Database extends DerbyPersistence {
    void clear() {
      after();
    }
  }

  @Intercepts(
      @Signature(
          type = Executor.class,
          method = "update",
          args = {MappedStatement.class, Object.class}))
  private static class WriteProbe implements Interceptor {
    @Override
    public Object intercept(Invocation invocation) throws Throwable {
      String statement = ((MappedStatement) invocation.getArgs()[0]).getId();
      List<String> writes = WRITES.get();
      if (writes != null) {
        writes.add(statement);
      }
      Object result = invocation.proceed();
      if (Boolean.TRUE.equals(FAIL_NEXT_BATCH.get())
          && statement.equals(OptimizerMapper.class.getName() + ".updateTouchTimes")) {
        FAIL_NEXT_BATCH.remove();
        throw new IllegalStateException("Injected heartbeat batch failure");
      }
      return result;
    }
  }
}
