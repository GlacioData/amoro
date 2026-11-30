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

package org.apache.amoro.server.table;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.client.AmsServerInfo;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.server.BucketAssignStore;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.ha.HighAvailabilityContainer;
import org.apache.amoro.server.persistence.PersistenceFailureReporter;
import org.apache.amoro.server.persistence.PersistenceUnavailableDuringStartupException;
import org.apache.amoro.table.TableRuntimeFactory;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

class TestTableServiceStartupDatabaseFailure {
  @Test
  void failedBucketSchedulerRegistrationLeavesServiceUninitialized() {
    new DerbyPersistence();
    Configurations config = new Configurations();
    config.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
    config.set(AmoroManagementConf.HA_BUCKET_TABLE_SYNC_INTERVAL, Duration.ZERO);
    HighAvailabilityContainer ha = mock(HighAvailabilityContainer.class);
    when(ha.getOptimizingServiceServerInfo()).thenReturn(mock(AmsServerInfo.class));
    BucketAssignStore assignments = mock(BucketAssignStore.class);
    DefaultTableService service =
        new DefaultTableService(
            config, mock(CatalogManager.class), mock(TableRuntimeFactory.class), ha, assignments);
    try {
      IllegalArgumentException failure =
          assertThrows(IllegalArgumentException.class, service::initialize);
      assertFalse(service.isInitialized());
      RuntimeException readFailure =
          assertTimeoutPreemptively(
              Duration.ofSeconds(2),
              () -> assertThrows(RuntimeException.class, () -> service.getRuntime(17L)));
      assertSame(failure, ((ExecutionException) readFailure.getCause()).getCause());
    } finally {
      service.dispose();
    }
  }

  @Test
  void firstCatalogScanStartsAfterServiceIsInitialized() throws Exception {
    new DerbyPersistence();
    CatalogManager catalogManager = mock(CatalogManager.class);
    DefaultTableService service =
        new DefaultTableService(
            new Configurations(), catalogManager, mock(TableRuntimeFactory.class));
    CompletableFuture<Boolean> initializedAtFirstScan = new CompletableFuture<>();
    when(catalogManager.getServerCatalogs())
        .thenAnswer(
            invocation -> {
              initializedAtFirstScan.complete(service.isInitialized());
              return Collections.emptyList();
            });
    try {
      service.initialize();
      assertTrue(initializedAtFirstScan.get(5, TimeUnit.SECONDS));
    } finally {
      service.dispose();
    }
  }

  @Test
  void assignmentReadFailureCannotBecomeAnEmptySuccessfulStartup() {
    Configurations config = new Configurations();
    config.set(AmoroManagementConf.HA_USE_MASTER_SLAVE_MODE, true);
    HighAvailabilityContainer ha = mock(HighAvailabilityContainer.class);
    when(ha.getOptimizingServiceServerInfo()).thenReturn(mock(AmsServerInfo.class));
    BucketAssignStore assignments = mock(BucketAssignStore.class);
    IllegalStateException failure =
        new IllegalStateException(new SQLException("connection lost", "08006"));
    when(assignments.getAssignments(any())).thenThrow(failure);
    DefaultTableService service =
        new DefaultTableService(
            config, mock(CatalogManager.class), mock(TableRuntimeFactory.class), ha, assignments);
    try (PersistenceFailureReporter.StartupScope scope =
        PersistenceFailureReporter.startupScope()) {
      PersistenceUnavailableDuringStartupException thrown =
          assertThrows(PersistenceUnavailableDuringStartupException.class, service::initialize);
      assertSame(failure, thrown.getCause());
    } finally {
      service.dispose();
    }
  }
}
