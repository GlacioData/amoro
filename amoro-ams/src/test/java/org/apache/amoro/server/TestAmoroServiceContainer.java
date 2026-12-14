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

import static org.apache.amoro.server.AmoroServiceContainer.HAState.FOLLOWER;
import static org.apache.amoro.server.AmoroServiceContainer.HAState.INITIALIZING;
import static org.apache.amoro.server.AmoroServiceContainer.HAState.LEADER;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.controlplane.reconcile.UnifiedProcessCancelService;
import org.apache.amoro.server.manager.FormatLifecyclePluginManager;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistenceUnavailableDuringStartupException;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.resource.OptimizerManager;
import org.apache.amoro.server.scheduler.inline.InlineTableExecutors;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.RuntimeHandlerChain;
import org.apache.amoro.server.table.TableManager;
import org.apache.amoro.server.table.TableService;
import org.apache.iceberg.common.DynFields;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import java.sql.SQLException;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class TestAmoroServiceContainer {

  private static final DynFields.UnboundField<Boolean> MASTER_SLAVE_MODE_FIELD =
      DynFields.builder().hiddenImpl(AmoroServiceContainer.class, "IS_MASTER_SLAVE_MODE").build();
  private static final DynFields.UnboundField<AmoroServiceContainer.HAState> HA_STATE_FIELD =
      DynFields.builder().hiddenImpl(AmoroServiceContainer.class, "haState").build();
  private static final DynFields.UnboundField<AmsAssignService> AMS_ASSIGN_SERVICE_FIELD =
      DynFields.builder().hiddenImpl(AmoroServiceContainer.class, "amsAssignService").build();
  private static final DynFields.UnboundField<TableManager> TABLE_MANAGER_FIELD =
      DynFields.builder().hiddenImpl(AmoroServiceContainer.class, "tableManager").build();
  private static final DynFields.UnboundField<TableService> TABLE_SERVICE_FIELD =
      DynFields.builder().hiddenImpl(AmoroServiceContainer.class, "tableService").build();

  private boolean originalMasterSlaveMode;

  @BeforeEach
  public void setUp() {
    originalMasterSlaveMode = MASTER_SLAVE_MODE_FIELD.asStatic().get();
    MASTER_SLAVE_MODE_FIELD.asStatic().set(false);
  }

  @AfterEach
  public void tearDown() {
    MASTER_SLAVE_MODE_FIELD.asStatic().set(originalMasterSlaveMode);
  }

  @Test
  public void testStartBaseServicesTransitionsToFollower() throws Exception {
    AmoroServiceContainer serviceContainer = mockServiceContainer(INITIALIZING);

    assertEquals(INITIALIZING, serviceContainer.getHaState());
    serviceContainer.startBaseServices();

    verify(serviceContainer).startRestServices();
    assertEquals(FOLLOWER, serviceContainer.getHaState());
  }

  @Test
  public void testFailedBaseServiceStartupRemainsInitializing() throws Exception {
    AmoroServiceContainer serviceContainer = mockServiceContainer(INITIALIZING);
    IllegalStateException startupFailure =
        new IllegalStateException("Failed to start REST service");
    doThrow(startupFailure).when(serviceContainer).startRestServices();

    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, serviceContainer::startBaseServices);

    assertSame(startupFailure, thrown);
    assertEquals(INITIALIZING, serviceContainer.getHaState());
  }

  @Test
  public void testStartBaseServicesDoesNotOverwriteLeaderState() throws Exception {
    AmoroServiceContainer serviceContainer = mockServiceContainer(LEADER);

    serviceContainer.startBaseServices();

    assertEquals(LEADER, serviceContainer.getHaState());
  }

  @Test
  public void testFailedLeaderServiceStartupCleansUp() throws Exception {
    AmoroServiceContainer serviceContainer = mockServiceContainer(INITIALIZING);
    serviceContainer.startBaseServices();
    MASTER_SLAVE_MODE_FIELD.asStatic().set(true);

    AmsAssignService amsAssignService = mock(AmsAssignService.class);
    AMS_ASSIGN_SERVICE_FIELD.bind(serviceContainer).set(amsAssignService);
    IllegalStateException startupFailure =
        new IllegalStateException("Failed to start leader service");
    doThrow(startupFailure).when(amsAssignService).start();
    doCallRealMethod().when(serviceContainer).startLeaderServices();
    doCallRealMethod().when(serviceContainer).stopLeaderServices();

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () -> {
              try {
                serviceContainer.startLeaderServices();
              } finally {
                serviceContainer.stopLeaderServices();
              }
            });

    assertSame(startupFailure, thrown);
    verify(amsAssignService).stop();
    assertEquals(FOLLOWER, serviceContainer.getHaState());
  }

  @Test
  public void testMasterSlaveStartupSeesSwallowedCleanupFailure() throws Exception {
    MASTER_SLAVE_MODE_FIELD.asStatic().set(true);
    AmoroServiceContainer container = mockServiceContainer(INITIALIZING);
    doAnswer(
            invocation -> {
              PersistenceFailureReporter.record(
                  PersistenceFailureReporter.Phase.POOL_CLEANUP,
                  new SQLException("lost during cleanup", "08006"));
              return null;
            })
        .when(container)
        .initializeOptimizingService();
    assertThrows(PersistenceUnavailableDuringStartupException.class, container::startBaseServices);
    assertEquals(INITIALIZING, container.getHaState());
    PersistenceFailureReporter.throwIfStartupFailed();
  }

  @Test
  public void testActiveStandbyStartupPropagatesFatalDatabaseFailure() throws Exception {
    AmoroServiceContainer container = mockServiceContainer(FOLLOWER);
    doCallRealMethod().when(container).startLeaderServices();
    doThrow(new SQLException("lost during initialization", "08006"))
        .when(container)
        .initializeOptimizingService();
    assertThrows(
        PersistenceUnavailableDuringStartupException.class, container::startLeaderServices);
    verify(container).stopLeaderServices();
    PersistenceFailureReporter.throwIfStartupFailed();
  }

  @Test
  public void testLeaderLoopPreservesFatalStartupFailureAcrossBothCleanupAttempts()
      throws Exception {
    AmoroServiceContainer container = mockServiceContainer(FOLLOWER);
    doCallRealMethod().when(container).runLeaderElectionLoop();
    doCallRealMethod().when(container).startLeaderServices();
    SQLException databaseFailure = new SQLException("connection lost", "08006");
    IllegalStateException startupCleanupFailure =
        new IllegalStateException("startup cleanup failed");
    IllegalStateException loopCleanupFailure = new IllegalStateException("loop cleanup failed");
    doThrow(databaseFailure).when(container).initializeOptimizingService();
    doThrow(startupCleanupFailure).doThrow(loopCleanupFailure).when(container).stopLeaderServices();

    PersistenceUnavailableDuringStartupException thrown =
        assertThrows(
            PersistenceUnavailableDuringStartupException.class, container::runLeaderElectionLoop);
    assertSame(databaseFailure, thrown.getCause());
    assertEquals(2, thrown.getSuppressed().length);
    assertSame(startupCleanupFailure, thrown.getSuppressed()[0]);
    assertSame(loopCleanupFailure, thrown.getSuppressed()[1]);
    verify(container).waitLeaderShip();
    PersistenceFailureReporter.throwIfStartupFailed();
  }

  @Test
  public void testLeaderLoopRetriesOrdinaryFailureAndPropagatesCleanupFailure() throws Exception {
    AmoroServiceContainer container = mockServiceContainer(FOLLOWER);
    doCallRealMethod().when(container).runLeaderElectionLoop();
    doThrow(new IllegalStateException("election failed"))
        .doNothing()
        .when(container)
        .waitLeaderShip();
    IllegalStateException cleanupFailure = new IllegalStateException("loop cleanup failed");
    doNothing().doThrow(cleanupFailure).when(container).stopLeaderServices();

    assertSame(
        cleanupFailure,
        assertThrows(IllegalStateException.class, container::runLeaderElectionLoop));
    verify(container, times(2)).waitLeaderShip();
    verify(container).startLeaderServices();
    verify(container).waitFollowerShip();
    verify(container, times(2)).stopLeaderServices();
  }

  @Test
  public void testTableServiceNotPublishedUntilInitializeCompletes() throws Exception {
    AmoroServiceContainer container = mockServiceContainer(FOLLOWER);
    TableManager tableManager = mock(TableManager.class);
    TABLE_MANAGER_FIELD.bind(container).set(tableManager);
    doCallRealMethod().when(container).getTableService();
    doCallRealMethod().when(container).initializeTableService(org.mockito.ArgumentMatchers.any());

    CountDownLatch initStarted = new CountDownLatch(1);
    CountDownLatch allowInitFinish = new CountDownLatch(1);
    TableService candidate = mock(TableService.class);
    doAnswer(
            invocation -> {
              initStarted.countDown();
              assertTrue(allowInitFinish.await(5, TimeUnit.SECONDS));
              return null;
            })
        .when(candidate)
        .initialize();

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> future = executor.submit(() -> container.initializeTableService(candidate));
      assertTrue(initStarted.await(5, TimeUnit.SECONDS));

      // Must remain unpublished while TableService.initialize() is still running.
      assertNull(container.getTableService());
      verify(tableManager, never()).setTableService(candidate);

      allowInitFinish.countDown();
      future.get(5, TimeUnit.SECONDS);

      assertSame(candidate, container.getTableService());
      verify(tableManager).setTableService(candidate);
    } finally {
      allowInitFinish.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  public void testFailedTableServiceInitializationDisposesUnpublishedCandidate() throws Exception {
    AmoroServiceContainer container = mockServiceContainer(FOLLOWER);
    TableManager tableManager = mock(TableManager.class);
    TABLE_MANAGER_FIELD.bind(container).set(tableManager);
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "serviceConfig")
        .build()
        .bind(container)
        .set(new Configurations());
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "optimizerManager")
        .build()
        .bind(container)
        .set(mock(OptimizerManager.class));
    doCallRealMethod().when(container).getTableService();
    doCallRealMethod().when(container).initializeOptimizingService();
    doCallRealMethod().when(container).initializeTableService(org.mockito.ArgumentMatchers.any());
    doCallRealMethod().when(container).disposeOptimizingService();

    IllegalStateException failure = new IllegalStateException("Table service startup failed");
    try (MockedConstruction<FormatLifecyclePluginManager> plugins =
            mockConstruction(FormatLifecyclePluginManager.class);
        MockedConstruction<ExecuteEngineManager> engines =
            mockConstruction(ExecuteEngineManager.class);
        MockedStatic<InlineTableExecutors> executors = mockStatic(InlineTableExecutors.class);
        MockedConstruction<DefaultTableService> services =
            mockConstruction(
                DefaultTableService.class,
                (candidate, context) -> doThrow(failure).when(candidate).initialize())) {
      executors
          .when(InlineTableExecutors::getInstance)
          .thenReturn(mock(InlineTableExecutors.class));

      assertSame(
          failure,
          assertThrows(IllegalStateException.class, container::initializeOptimizingService));
      assertNull(container.getTableService());
      verifyNoInteractions(tableManager);
      verify(services.constructed().get(0)).dispose();
      verify(plugins.constructed().get(0)).close();
      verify(engines.constructed().get(0)).close();
    } finally {
      container.disposeOptimizingService();
    }
  }

  @Test
  public void testInitializeAndDisposeWiresPluginAndEngineManagersInOrder() throws Exception {
    AmoroServiceContainer container = mockServiceContainer(FOLLOWER);
    Configurations config = new Configurations();
    TableManager tableManager = mock(TableManager.class);
    TABLE_MANAGER_FIELD.bind(container).set(tableManager);
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "serviceConfig")
        .build()
        .bind(container)
        .set(config);
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "catalogManager")
        .build()
        .bind(container)
        .set(mock(CatalogManager.class));
    DynFields.builder()
        .hiddenImpl(AmoroServiceContainer.class, "optimizerManager")
        .build()
        .bind(container)
        .set(mock(OptimizerManager.class));
    doCallRealMethod().when(container).getTableService();
    doCallRealMethod().when(container).initializeOptimizingService();
    doCallRealMethod().when(container).initializeTableService(org.mockito.ArgumentMatchers.any());
    doCallRealMethod().when(container).disposeOptimizingService();

    FormatLifecyclePlugin enabledPlugin = mock(FormatLifecyclePlugin.class);
    RuntimeHandlerChain optimizingHandler = mock(RuntimeHandlerChain.class);
    AtomicReference<FormatLifecyclePluginManager> passedPluginManager = new AtomicReference<>();
    AtomicReference<ExecuteEngineManager> passedEngineManager = new AtomicReference<>();
    AtomicReference<UnifiedProcessCancelService> passedCancelService = new AtomicReference<>();
    try (MockedConstruction<ExecuteEngineManager> engines =
            mockConstruction(ExecuteEngineManager.class);
        MockedConstruction<FormatLifecyclePluginManager> plugins =
            mockConstruction(
                FormatLifecyclePluginManager.class,
                (manager, context) ->
                    when(manager.listEnabledPlugins())
                        .thenReturn(Collections.singletonList(enabledPlugin)));
        MockedConstruction<DefaultTableRuntimeFactory> runtimeFactories =
            mockConstruction(DefaultTableRuntimeFactory.class);
        MockedStatic<InlineTableExecutors> executors = mockStatic(InlineTableExecutors.class);
        MockedConstruction<DefaultTableService> services =
            mockConstruction(DefaultTableService.class);
        MockedConstruction<DefaultOptimizingService> optimizingServices =
            mockConstruction(
                DefaultOptimizingService.class,
                (mock, context) -> {
                  when(mock.getTableRuntimeHandler()).thenReturn(optimizingHandler);
                  if (context.arguments().size() == 9) {
                    passedPluginManager.set(
                        (FormatLifecyclePluginManager) context.arguments().get(6));
                    passedEngineManager.set((ExecuteEngineManager) context.arguments().get(7));
                    passedCancelService.set(
                        (UnifiedProcessCancelService) context.arguments().get(8));
                  }
                })) {
      executors
          .when(InlineTableExecutors::getInstance)
          .thenReturn(mock(InlineTableExecutors.class));

      container.initializeOptimizingService();

      ExecuteEngineManager engineManager = engines.constructed().get(0);
      FormatLifecyclePluginManager pluginManager = plugins.constructed().get(0);
      DefaultTableRuntimeFactory runtimeFactory = runtimeFactories.constructed().get(0);
      DefaultTableService tableService = services.constructed().get(0);
      DefaultOptimizingService optimizingService = optimizingServices.constructed().get(0);

      InOrder startupOrder = inOrder(engineManager, pluginManager, runtimeFactory, tableService);
      startupOrder.verify(engineManager).initialize();
      startupOrder.verify(pluginManager).initialize(config, engineManager);
      startupOrder
          .verify(runtimeFactory)
          .initializeLifecyclePlugins(Collections.singletonList(enabledPlugin));
      startupOrder.verify(tableService).initialize();
      // Only DefaultOptimizingService's unified handler chain is attached (never ProcessService).
      verify(tableService, times(1)).addHandlerChain(org.mockito.ArgumentMatchers.any());
      verify(tableService).addHandlerChain(optimizingHandler);

      UnifiedProcessCancelService sharedCancelService =
          (UnifiedProcessCancelService)
              DynFields.builder()
                  .hiddenImpl(AmoroServiceContainer.class, "processCancelService")
                  .build()
                  .bind(container)
                  .get();
      assertSame(pluginManager, passedPluginManager.get());
      assertSame(engineManager, passedEngineManager.get());
      assertSame(sharedCancelService, passedCancelService.get());

      container.disposeOptimizingService();

      InOrder teardownOrder =
          inOrder(tableService, optimizingService, pluginManager, engineManager);
      teardownOrder.verify(tableService).dispose();
      teardownOrder.verify(optimizingService).dispose();
      teardownOrder.verify(pluginManager).close();
      teardownOrder.verify(engineManager).close();
    }
  }

  @Test
  public void testDisposeOptimizingServiceClearsTableManagerReference() throws Exception {
    AmoroServiceContainer container = mockServiceContainer(LEADER);
    TableManager tableManager = mock(TableManager.class);
    TableService tableService = mock(TableService.class);
    TABLE_MANAGER_FIELD.bind(container).set(tableManager);
    TABLE_SERVICE_FIELD.bind(container).set(tableService);
    doCallRealMethod().when(container).getTableService();
    doCallRealMethod().when(container).disposeOptimizingService();

    container.disposeOptimizingService();

    assertNull(container.getTableService());
    verify(tableManager).setTableService(null);
    verify(tableService).dispose();
  }

  private AmoroServiceContainer mockServiceContainer(AmoroServiceContainer.HAState haState)
      throws Exception {
    AmoroServiceContainer serviceContainer = mock(AmoroServiceContainer.class);
    HA_STATE_FIELD.bind(serviceContainer).set(haState);
    doCallRealMethod().when(serviceContainer).getHaState();
    doCallRealMethod().when(serviceContainer).startBaseServices();
    return serviceContainer;
  }
}
