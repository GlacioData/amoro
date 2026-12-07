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

package org.apache.amoro.server.optimizing.maintainer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.config.DataExpirationConfig;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.config.TagConfiguration;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.formats.iceberg.maintainer.MixedTableMaintainer;
import org.apache.amoro.hive.utils.HiveLocationUtil;
import org.apache.amoro.maintainer.MaintainerMetrics;
import org.apache.amoro.maintainer.OptimizingInfo;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.mixed.CatalogLoader;
import org.apache.amoro.mixed.MixedFormatCatalog;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DerbyPersistence;
import org.apache.amoro.server.table.TableConfigurations;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.PrimaryKeySpec;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/** Utility class for creating test TableMaintainerContext instances. */
public class TestTableMaintainerContext {

  /** Create a test TableMaintainerContext for the given MixedTable. */
  public static TableMaintainerContext of(MixedTable table) {
    return new Impl(TableConfigurations.parseTableConfig(table.properties()), table);
  }

  /** Create a test TableMaintainerContext for the given KeyedTable. */
  public static TableMaintainerContext of(KeyedTable table) {
    return new Impl(TableConfigurations.parseTableConfig(table.properties()));
  }

  /** Create a test TableMaintainerContext for the given UnkeyedTable. */
  public static TableMaintainerContext of(UnkeyedTable table) {
    return new Impl(TableConfigurations.parseTableConfig(table.properties()));
  }

  /** Test implementation of TableMaintainerContext. */
  public static class Impl implements TableMaintainerContext {
    private final TableConfiguration tableConfiguration;
    private OptimizingInfo optimizingInfo;
    private final MixedTable mixedTable;

    public Impl(TableConfiguration tableConfiguration) {
      this.tableConfiguration = tableConfiguration;
      this.optimizingInfo = OptimizingInfo.EMPTY;
      this.mixedTable = null;
    }

    public Impl(TableConfiguration tableConfiguration, MixedTable mixedTable) {
      this.tableConfiguration = tableConfiguration;
      this.optimizingInfo = OptimizingInfo.EMPTY;
      this.mixedTable = mixedTable;
    }

    public void setOptimizingInfo(OptimizingInfo optimizingInfo) {
      this.optimizingInfo = optimizingInfo;
    }

    @Override
    public TableConfiguration getTableConfiguration() {
      return tableConfiguration;
    }

    @Override
    public MaintainerMetrics getMetrics() {
      return MaintainerMetrics.NOOP;
    }

    @Override
    public OptimizingInfo getOptimizingInfo() {
      return optimizingInfo;
    }

    @Override
    public Set<String> getHiveLocationPaths() {
      // Use HiveLocationUtil to get Hive location paths
      if (mixedTable == null) {
        return Collections.emptySet();
      }
      return HiveLocationUtil.getHiveLocation(mixedTable);
    }
  }

  private final TestDerby derby = new TestDerby();

  @AfterEach
  void cleanupDerby() {
    derby.after();
  }

  private static final class TestDerby extends DerbyPersistence {
    @Override
    public void after() {
      super.after();
    }
  }

  private static ServerTableIdentifier insertTableRuntimeRow(String tableName, TableFormat format) {
    ServerTableIdentifier id = ServerTableIdentifier.of("cat", "db", tableName, format);
    new PersistentFixture().createTableRuntime(id);
    return id;
  }

  @Test
  void defaultAndChangeDomainPinsRemainIsolatedAndPreserveOrder() {
    ServerTableIdentifier mixedId = insertTableRuntimeRow("mixed_tbl", TableFormat.MIXED_ICEBERG);
    DefaultTableRuntime mixedRuntime = mock(DefaultTableRuntime.class);
    when(mixedRuntime.getTableIdentifier()).thenReturn(mixedId);
    when(mixedRuntime.getOptimizingStatus()).thenReturn(OptimizingStatus.IDLE);

    VersionPinStore store = new VersionPinStore();
    store.addPin(
        mixedId.getId(),
        VersionPin.of(
            101L, TableActionClass.REWRITE_DATA, TableVersionStamp.BASE_DOMAIN, 1001L, 500L, 1L));
    store.addPin(
        mixedId.getId(),
        VersionPin.of(
            102L, TableActionClass.BUILD_INDEX, TableVersionStamp.DEFAULT_DOMAIN, 1002L, 300L, 2L));
    store.addPin(
        mixedId.getId(),
        VersionPin.of(
            103L, TableActionClass.REWRITE_DATA, TableVersionStamp.CHANGE_DOMAIN, 2001L, 100L, 3L));
    store.addPin(
        mixedId.getId(),
        VersionPin.of(
            104L, TableActionClass.REWRITE_DATA, TableVersionStamp.CHANGE_DOMAIN, 2002L, 200L, 4L));

    DefaultTableMaintainerContext context = new DefaultTableMaintainerContext(mixedRuntime, store);
    assertEquals(Arrays.asList(1001L, 1002L), new ArrayList<>(context.getPinnedVersionIds()));
    assertEquals(
        Arrays.asList(1001L, 1002L),
        new ArrayList<>(context.getPinnedVersionIds(TableVersionStamp.DEFAULT_DOMAIN)));
    assertEquals(
        Arrays.asList(1001L, 1002L),
        new ArrayList<>(context.getPinnedVersionIds(TableVersionStamp.BASE_DOMAIN)));
    assertEquals(
        Arrays.asList(2001L, 2002L),
        new ArrayList<>(context.getPinnedVersionIds(TableVersionStamp.CHANGE_DOMAIN)));
    assertTrue(context.getOptimizingInfo().isProcessing());
    assertEquals(1002L, context.getOptimizingInfo().getTargetSnapshotId());

    // Change-only pin still marks table as processing so expiry stays guarded, without exposing
    // change snapshot IDs as base target snapshots.
    ServerTableIdentifier changeOnlyId =
        insertTableRuntimeRow("change_only_tbl", TableFormat.MIXED_ICEBERG);
    DefaultTableRuntime changeOnlyRuntime = mock(DefaultTableRuntime.class);
    when(changeOnlyRuntime.getTableIdentifier()).thenReturn(changeOnlyId);
    when(changeOnlyRuntime.getOptimizingStatus()).thenReturn(OptimizingStatus.IDLE);
    store.addPin(
        changeOnlyId.getId(),
        VersionPin.of(
            201L, TableActionClass.REWRITE_DATA, TableVersionStamp.CHANGE_DOMAIN, 3001L, 100L, 1L));

    DefaultTableMaintainerContext changeOnlyContext =
        new DefaultTableMaintainerContext(changeOnlyRuntime, store);
    assertTrue(changeOnlyContext.getPinnedVersionIds().isEmpty());
    assertEquals(
        Collections.singletonList(3001L),
        new ArrayList<>(changeOnlyContext.getPinnedVersionIds(TableVersionStamp.CHANGE_DOMAIN)));
    assertTrue(changeOnlyContext.getOptimizingInfo().isProcessing());
    assertEquals(Long.MAX_VALUE, changeOnlyContext.getOptimizingInfo().getTargetSnapshotId());

    store.removePin(changeOnlyId.getId(), 201L);
    assertFalse(changeOnlyContext.getOptimizingInfo().isProcessing());
    assertTrue(changeOnlyContext.getPinnedVersionIds(TableVersionStamp.CHANGE_DOMAIN).isEmpty());
  }

  @Test
  void mixedTableMaintainerPreservesChangeDomainVersionPinDuringExpire(@TempDir Path tempDir)
      throws Exception {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.required(2, "name", Types.StringType.get()));
    Map<String, String> catalogProps = new HashMap<>();
    catalogProps.put(CatalogMetaProperties.KEY_WAREHOUSE, tempDir.resolve("wh").toUri().toString());
    catalogProps.put(CatalogUtil.ICEBERG_CATALOG_TYPE, CatalogMetaProperties.CATALOG_TYPE_HADOOP);
    catalogProps.put(CatalogMetaProperties.TABLE_FORMATS, TableFormat.MIXED_ICEBERG.name());
    MixedFormatCatalog catalog =
        CatalogLoader.createCatalog(
            "ctx_mixed_cat",
            CatalogMetaProperties.CATALOG_TYPE_HADOOP,
            catalogProps,
            TableMetaStore.EMPTY);
    catalog.createDatabase("db");
    KeyedTable keyedTable =
        catalog
            .newTableBuilder(TableIdentifier.of("ctx_mixed_cat", "db", "change_pin_tbl"), schema)
            .withPrimaryKeySpec(PrimaryKeySpec.builderFor(schema).addColumn("id").build())
            .create()
            .asKeyedTable();

    long snap1 = commitChangeAppend(keyedTable, tempDir, "change-1.parquet", 0L);
    long snap2 =
        commitChangeAppend(
            keyedTable,
            tempDir,
            "change-2.parquet",
            keyedTable.changeTable().snapshot(snap1).timestampMillis());
    commitChangeAppend(
        keyedTable,
        tempDir,
        "change-3.parquet",
        keyedTable.changeTable().snapshot(snap2).timestampMillis());

    long cutoff = keyedTable.changeTable().snapshot(snap2).timestampMillis() + 1L;
    TableConfiguration config = new TableConfiguration();
    config.setExpireSnapshotEnabled(true);
    config.setSnapshotMinCount(1);
    config.setSnapshotTTLMinutes(0L);
    config.setChangeDataTTLMinutes(0L);
    config.setExpiringDataConfig(new DataExpirationConfig());
    config.setTagConfiguration(new TagConfiguration());

    ServerTableIdentifier tableId =
        insertTableRuntimeRow("change_pin_tbl", TableFormat.MIXED_ICEBERG);
    DefaultTableRuntime runtime = mock(DefaultTableRuntime.class);
    when(runtime.getTableIdentifier()).thenReturn(tableId);
    when(runtime.getOptimizingStatus()).thenReturn(OptimizingStatus.IDLE);
    when(runtime.getTableConfiguration()).thenReturn(config);

    VersionPinStore store = new VersionPinStore();
    long processId = 909L;
    store.addPin(
        tableId.getId(),
        VersionPin.of(
            processId,
            TableActionClass.REWRITE_DATA,
            TableVersionStamp.CHANGE_DOMAIN,
            snap1,
            keyedTable.changeTable().snapshot(snap1).timestampMillis(),
            System.currentTimeMillis()));

    DefaultTableMaintainerContext context = new DefaultTableMaintainerContext(runtime, store);
    MixedTableMaintainer maintainer = new MixedTableMaintainer(keyedTable, context);
    maintainer.getChangeMaintainer().expireSnapshots(cutoff, 1);

    keyedTable.changeTable().refresh();
    assertNotNull(
        keyedTable.changeTable().snapshot(snap1),
        "Pinned CHANGE_DOMAIN snapshot older than TTL must stay preserved");

    store.removePin(tableId.getId(), processId);
    maintainer.getChangeMaintainer().expireSnapshots(cutoff, 1);

    keyedTable.changeTable().refresh();
    assertNull(
        keyedTable.changeTable().snapshot(snap1),
        "Unpinned CHANGE_DOMAIN snapshot older than TTL should expire cleanly");
  }

  private static long commitChangeAppend(
      KeyedTable keyedTable, Path tempDir, String fileName, long minPrevTs)
      throws InterruptedException {
    while (System.currentTimeMillis() <= minPrevTs) {
      Thread.sleep(2L);
    }
    DataFile file =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(tempDir.resolve(fileName).toString())
            .withFileSizeInBytes(128L)
            .withRecordCount(5L)
            .build();
    AppendFiles append = keyedTable.changeTable().newAppend();
    append.appendFile(file);
    append.commit();
    return keyedTable.changeTable().currentSnapshot().snapshotId();
  }

  private static final class PersistentFixture extends PersistentBase {
    private void createTableRuntime(ServerTableIdentifier id) {
      doAs(TableMetaMapper.class, mapper -> mapper.insertTable(id));
      TableRuntimeMeta meta = new TableRuntimeMeta();
      meta.setTableId(id.getId());
      meta.setGroupName("default");
      meta.setStatusCode(0);
      doAs(TableRuntimeMapper.class, mapper -> mapper.insertRuntime(meta));
    }
  }
}
