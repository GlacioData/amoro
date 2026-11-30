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

package org.apache.amoro.server.dashboard;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.server.catalog.CatalogManager;
import org.apache.amoro.server.dashboard.model.OverviewTopTableItem;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableService;
import org.apache.amoro.server.table.RuntimeHealthSnapshot;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.table.TableRuntimeFactory;
import org.apache.amoro.table.TableSummary;
import org.apache.amoro.table.health.TableHealthDetails;
import org.apache.amoro.table.health.TableHealthEvaluation;
import org.apache.iceberg.common.DynFields;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.Optional;

class TestOverviewPaimonHealthProjection {

  @Test
  void usesRuntimeHealthForPaimonWhileKeepingPersistedFileStatistics() {
    TableService tableService = mock(TableService.class);
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    TableHealthDetails details = healthDetails("runtime-key");
    when(runtime.getRuntimeHealthSnapshot())
        .thenReturn(
            Optional.of(
                new RuntimeHealthSnapshot(
                    72,
                    details,
                    new TableHealthEvaluation(
                        "SUCCESS", false, "1", "1", 1L, false, Collections.emptyList()))));
    when(tableService.getRuntime(17L)).thenReturn(runtime);
    OverviewManager manager = new OverviewManager(10, Duration.ZERO, () -> tableService);

    OverviewTopTableItem item =
        manager
            .toTopTableItem(
                ServerTableIdentifier.of(17L, "catalog", "database", "table", TableFormat.PAIMON),
                runtimeMeta(91, 7, 700L))
            .get();

    assertEquals(72, item.getHealthScore());
    assertEquals(7, item.getFileCount());
    assertEquals(700L, item.getTableSize());
  }

  @Test
  void returnsPersistedStatisticsWithoutWaitingForRuntimeInitialization() {
    DefaultTableService service =
        new DefaultTableService(
            new Configurations(), mock(CatalogManager.class), mock(TableRuntimeFactory.class));
    OverviewManager manager = new OverviewManager(10, Duration.ZERO, () -> service);
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of(17L, "catalog", "database", "table", TableFormat.PAIMON);
    try {
      OverviewTopTableItem item =
          assertTimeoutPreemptively(
              Duration.ofSeconds(2),
              () -> manager.toTopTableItem(identifier, runtimeMeta(91, 7, 700L)).get());
      assertEquals(-1, item.getHealthScore());
      assertEquals(7, item.getFileCount());
      assertEquals(700L, item.getTableSize());
    } finally {
      service.dispose();
    }
  }

  @Test
  void cachedTableListDoesNotWaitForRuntimeInitialization() throws Exception {
    DefaultTableService service =
        new DefaultTableService(
            new Configurations(), mock(CatalogManager.class), mock(TableRuntimeFactory.class));
    try {
      OverviewManager manager = new OverviewManager(10, Duration.ZERO, () -> service);
      OverviewTopTableItem cachedStatistics = new OverviewTopTableItem("catalog.database.table");
      cachedStatistics.setHealthScore(91);
      cachedStatistics.setFileCount(7);
      cachedStatistics.setTableSize(700L);
      DynFields.builder()
          .hiddenImpl(OverviewManager.class, "allTopTableItem")
          .build()
          .bind(manager)
          .set(
              Collections.singletonList(
                  new OverviewManager.CachedTopTableItem(cachedStatistics, 17L)));

      OverviewTopTableItem item =
          assertTimeoutPreemptively(
              Duration.ofSeconds(2), () -> manager.getAllTopTableItem().get(0));
      assertEquals(-1, item.getHealthScore());
      assertEquals(7, item.getFileCount());
      assertEquals(700L, item.getTableSize());
    } finally {
      service.dispose();
    }
  }

  @Test
  void returnsUnavailablePaimonHealthWhenRuntimeSnapshotIsMissing() {
    TableService tableService = mock(TableService.class);
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    when(runtime.getRuntimeHealthSnapshot()).thenReturn(Optional.empty());
    when(tableService.getRuntime(17L)).thenReturn(runtime);
    OverviewManager manager = new OverviewManager(10, Duration.ZERO, () -> tableService);

    OverviewTopTableItem item =
        manager
            .toTopTableItem(
                ServerTableIdentifier.of(17L, "catalog", "database", "table", TableFormat.PAIMON),
                runtimeMeta(91, 7, 700L))
            .get();

    assertEquals(-1, item.getHealthScore());
  }

  @Test
  void doesNotPublishHistoricalScoresAsCurrentHealth() {
    TableService service = mock(TableService.class);
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    when(service.getRuntime(17L)).thenReturn(runtime);
    OverviewManager manager = new OverviewManager(10, Duration.ZERO, () -> service);
    for (String status : java.util.Arrays.asList("FAILED", "STALE", "PARTIAL")) {
      RuntimeHealthSnapshot historical =
          new RuntimeHealthSnapshot(
              100,
              healthDetails("old"),
              new TableHealthEvaluation(status, true, "2", "2", 2L, true, Collections.emptyList()));
      when(runtime.getRuntimeHealthSnapshot()).thenReturn(Optional.of(historical));
      assertEquals(
          -1,
          manager
              .toTopTableItem(
                  ServerTableIdentifier.of(17L, "c", "d", "t", TableFormat.PAIMON),
                  runtimeMeta(100, 7, 700))
              .get()
              .getHealthScore());
      assertEquals(100, historical.getHealthScore());
    }
  }

  @Test
  void cachedStatisticsCannotKeepAStaleScoreAlive() throws Exception {
    TableService service = mock(TableService.class);
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    when(service.getRuntime(17L)).thenReturn(runtime);
    OverviewManager manager = new OverviewManager(10, Duration.ZERO, () -> service);
    OverviewTopTableItem paimon = new OverviewTopTableItem("c.d.paimon");
    paimon.setFileCount(7);
    paimon.setHealthScore(72);
    OverviewTopTableItem iceberg = new OverviewTopTableItem("c.d.iceberg");
    iceberg.setHealthScore(91);
    java.lang.reflect.Field cache = OverviewManager.class.getDeclaredField("allTopTableItem");
    cache.setAccessible(true);
    cache.set(
        manager,
        java.util.Arrays.asList(
            new OverviewManager.CachedTopTableItem(paimon, 17L),
            new OverviewManager.CachedTopTableItem(iceberg, null)));
    when(runtime.getRuntimeHealthSnapshot())
        .thenReturn(
            Optional.of(
                new RuntimeHealthSnapshot(
                    72,
                    healthDetails("old"),
                    new TableHealthEvaluation(
                        "SUCCESS", false, "1", "1", 1L, false, Collections.emptyList()))));
    assertEquals(72, manager.getAllTopTableItem().get(0).getHealthScore());
    when(runtime.getRuntimeHealthSnapshot())
        .thenReturn(
            Optional.of(
                new RuntimeHealthSnapshot(
                    72,
                    healthDetails("old"),
                    new TableHealthEvaluation(
                        "STALE", true, "2", "1", 1L, false, Collections.emptyList()))));
    java.util.List<OverviewTopTableItem> projected = manager.getAllTopTableItem();
    assertEquals(-1, projected.get(0).getHealthScore());
    assertEquals(7, projected.get(0).getFileCount());
    assertEquals(91, projected.get(1).getHealthScore());
    assertEquals(72, paimon.getHealthScore());
    when(runtime.getRuntimeHealthSnapshot()).thenReturn(Optional.empty());
    assertEquals(-1, manager.getAllTopTableItem().get(0).getHealthScore());
  }

  @Test
  void keepsPersistedHealthForIceberg() {
    TableService tableService = mock(TableService.class);
    OverviewManager manager = new OverviewManager(10, Duration.ZERO, () -> tableService);

    OverviewTopTableItem item =
        manager
            .toTopTableItem(
                ServerTableIdentifier.of(
                    18L, "catalog", "database", "iceberg_table", TableFormat.ICEBERG),
                runtimeMeta(91, 7, 700L))
            .get();

    assertEquals(91, item.getHealthScore());
  }

  private TableRuntimeMeta runtimeMeta(int healthScore, int fileCount, long fileSize) {
    TableSummary summary = new TableSummary();
    summary.setHealthScore(healthScore);
    summary.setTotalFileCount(fileCount);
    summary.setTotalFileSize(fileSize);
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableSummary(summary);
    return meta;
  }

  private TableHealthDetails healthDetails(String evaluationKey) {
    return new TableHealthDetails(
        "paimon-primary-key-health-v2",
        1L,
        null,
        1L,
        "fingerprint",
        evaluationKey,
        Collections.emptyList(),
        Collections.emptyMap(),
        Collections.emptyList());
  }
}
