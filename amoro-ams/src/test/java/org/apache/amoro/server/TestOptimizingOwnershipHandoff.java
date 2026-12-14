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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.client.AmsServerInfo;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.exception.BucketAssignStoreException;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.sharding.TableRemovalCause;
import org.apache.amoro.server.ha.HighAvailabilityContainer;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.RuntimeHandlerChain;
import org.apache.amoro.server.table.TableService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.Optional;
import java.util.function.Supplier;

public class TestOptimizingOwnershipHandoff {

  private static final String GROUP_NAME = "ownership-handoff";
  private static final String BUCKET_ID = "7";

  private final TableService tableService = mock(TableService.class);
  private final BucketAssignStore assignStore = mock(BucketAssignStore.class);
  private final HighAvailabilityContainer haContainer = mock(HighAvailabilityContainer.class);
  private final CatalogManager catalogManager = mock(CatalogManager.class);
  private final OptimizerManager optimizerManager = mock(OptimizerManager.class);
  private final OptimizingControlPlaneRuntime plane = mock(OptimizingControlPlaneRuntime.class);
  private final DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
  private final AmoroTable<?> table = mock(AmoroTable.class);
  private final AmsServerInfo currentNode = new AmsServerInfo();

  private DefaultOptimizingService service;
  private RuntimeHandlerChain handler;

  @BeforeEach
  void setUp() throws Exception {
    Configurations configurations = new Configurations();
    configurations.setBoolean(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
    service =
        new DefaultOptimizingService(
            configurations,
            catalogManager,
            optimizerManager,
            tableService,
            assignStore,
            haContainer,
            null,
            null,
            null);
    handler = service.getTableRuntimeHandler();
    markInitialized(handler);
    service.createResourceGroup(new ResourceGroup.Builder(GROUP_NAME, "local").build());
    service.controlPlane().close();
    Field controlPlane = DefaultOptimizingService.class.getDeclaredField("controlPlane");
    controlPlane.setAccessible(true);
    controlPlane.set(service, plane);

    ServerTableIdentifier identifier = mock(ServerTableIdentifier.class);
    when(identifier.getId()).thenReturn(1L);
    when(runtime.getTableIdentifier()).thenReturn(identifier);
    when(runtime.getFormat()).thenReturn(TableFormat.PAIMON);
    when(runtime.getGroupName()).thenReturn(GROUP_NAME);
    when(tableService.isCurrentRuntime(runtime)).thenReturn(true);
    when(tableService.getCurrentRuntimeBucketId(runtime)).thenReturn(Optional.of(BUCKET_ID));
    when(haContainer.getOptimizingServiceServerInfo()).thenReturn(currentNode);
  }

  @AfterEach
  void tearDown() {
    service.dispose();
  }

  @Test
  void ownershipLostDetachesWithoutReleasingProcess() throws Exception {
    when(assignStore.getAssignments(currentNode)).thenReturn(Collections.emptyList());

    handler.fireTableRemoved(runtime, TableRemovalCause.SHARD_MIGRATED);

    verify(plane).detach(runtime);
  }

  @Test
  void unknownOwnershipDetachesWithoutReleasingProcess() {
    when(tableService.getCurrentRuntimeBucketId(runtime)).thenReturn(Optional.empty());

    handler.fireTableRemoved(runtime, TableRemovalCause.SHARD_MIGRATED);

    verify(plane).detach(runtime);
  }

  @Test
  void assignmentReadFailureDetachesWithoutReleasingProcess() throws Exception {
    when(assignStore.getAssignments(currentNode))
        .thenThrow(new BucketAssignStoreException("assignment unavailable"));

    handler.fireTableRemoved(runtime, TableRemovalCause.SHARD_MIGRATED);

    verify(plane).detach(runtime);
  }

  @Test
  void ownedDropRevokesTheMailboxRegistration() throws Exception {
    when(assignStore.getAssignments(currentNode)).thenReturn(Collections.singletonList(BUCKET_ID));

    assertEquals(OptimizingOwnership.OWNED, service.currentOwnership(runtime));
    handler.fireTableRemoved(runtime, TableRemovalCause.TABLE_DROPPED);

    org.mockito.ArgumentCaptor<Runnable> afterDrop =
        org.mockito.ArgumentCaptor.forClass(Runnable.class);
    verify(runtime).bindManagedDrop(afterDrop.capture());
    verify(plane, never()).detach(runtime);
    afterDrop.getValue().run();
    verify(plane).detach(runtime);
  }

  @Test
  void ownershipGainedRecoversBeforeScheduling() throws Exception {
    when(assignStore.getAssignments(currentNode)).thenReturn(Collections.singletonList(BUCKET_ID));

    handler.fireTableAdded(table, runtime);

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Supplier<OptimizingGroupCoordinator>> supplierCaptor =
        ArgumentCaptor.forClass(Supplier.class);
    verify(plane).refreshGroupBinding(eq(runtime), supplierCaptor.capture());
    assertNotNull(supplierCaptor.getValue().get());
    verify(plane, never()).refresh(runtime);
  }

  @Test
  void unownedOrUnknownAdditionDoesNotRecover() throws Exception {
    when(assignStore.getAssignments(currentNode)).thenReturn(Collections.emptyList());
    handler.fireTableAdded(table, runtime);

    when(tableService.getCurrentRuntimeBucketId(runtime)).thenReturn(Optional.empty());
    handler.fireTableAdded(table, runtime);

    verify(plane, never()).refreshGroupBinding(eq(runtime), any());
    verify(plane, never()).attach(eq(runtime), any());
    verify(plane, never()).refresh(runtime);
  }

  @Test
  void shutdownWaitsForInFlightGroupSyncAndBarsRegistration() throws Exception {
    Field field = DefaultOptimizingService.class.getDeclaredField("optimizingConfigWatcher");
    field.setAccessible(true);
    Runnable watcher = (Runnable) field.get(service);
    Field schedulerField = watcher.getClass().getDeclaredField("scheduler");
    schedulerField.setAccessible(true);
    java.util.concurrent.ScheduledExecutorService scheduler =
        (java.util.concurrent.ScheduledExecutorService) schedulerField.get(watcher);
    java.util.concurrent.CountDownLatch listing = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch interrupted = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch resume = new java.util.concurrent.CountDownLatch(1);
    ResourceGroup late = new ResourceGroup.Builder("after-shutdown", "local").build();
    when(optimizerManager.listResourceGroups())
        .thenAnswer(
            invocation -> {
              listing.countDown();
              try {
                resume.await();
              } catch (InterruptedException expected) {
                interrupted.countDown();
                resume.await();
                Thread.currentThread().interrupt();
              }
              return Collections.singletonList(late);
            });

    java.util.concurrent.ExecutorService caller =
        java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      scheduler.execute(watcher);
      assertTrue(listing.await(5, java.util.concurrent.TimeUnit.SECONDS));
      java.util.concurrent.Future<?> shutdown = caller.submit(service::dispose);
      assertTrue(interrupted.await(5, java.util.concurrent.TimeUnit.SECONDS));
      assertFalse(shutdown.isDone());
      resume.countDown();
      shutdown.get(5, java.util.concurrent.TimeUnit.SECONDS);
      assertTrue(scheduler.isTerminated());
      verify(plane, never()).createGroup(eq(late.getName()), any());
    } finally {
      resume.countDown();
      caller.shutdownNow();
    }
  }

  private static void markInitialized(RuntimeHandlerChain handler) throws Exception {
    Field field = RuntimeHandlerChain.class.getDeclaredField("initialized");
    field.setAccessible(true);
    field.setBoolean(handler, true);
  }
}
