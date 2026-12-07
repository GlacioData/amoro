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

package org.apache.amoro.hive.controlplane;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import org.apache.amoro.TableFormat;
import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.data.DefaultKeyedFile;
import org.apache.amoro.formats.iceberg.controlplane.MixedCommitPublicationProbe;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtension;
import org.apache.amoro.formats.iceberg.spi.MixedHiveExtensionLoader;
import org.apache.amoro.hive.HMSClientPool;
import org.apache.amoro.hive.TestHMS;
import org.apache.amoro.hive.catalog.HiveCatalogTestHelper;
import org.apache.amoro.hive.catalog.HiveTableTestHelper;
import org.apache.amoro.hive.catalog.MixedHiveCatalog;
import org.apache.amoro.hive.io.HiveDataTestHelpers;
import org.apache.amoro.hive.optimizing.MixedHiveExtensionImpl;
import org.apache.amoro.hive.optimizing.MixedHiveRewriteExecutorFactory;
import org.apache.amoro.hive.table.KeyedHiveTable;
import org.apache.amoro.hive.table.SupportHive;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.properties.HiveTableProperties;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.TableBuilder;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.amoro.utils.CatalogUtil;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.data.Record;
import org.apache.thrift.TException;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.ServiceLoader;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Tests {@link MixedHiveTaskRecoveryCodecProvider} SPI discovery, strict GZIP CWE-502 class
 * allowlisting for Hive-backed {@link RewriteFilesInput} graphs (without {@code java.*}
 * exemptions), and {@link MixedHiveExtensionImpl#syncHiveMetadataIdempotently(MixedTable)}
 * (BLOCKING-3, BLOCKING-6).
 */
public class TestMixedHiveControlPlaneAdapters {

  @ClassRule public static final TestHMS TEST_HMS = new TestHMS();

  @Rule public final TemporaryFolder tempFolder = new TemporaryFolder();

  @Test
  public void testSpiDiscoveryAndStrictAllowlistForKeyedAndUnkeyedHiveTables() throws Exception {
    boolean foundCodecProvider = false;
    for (TaskRecoveryCodecProvider provider : ServiceLoader.load(TaskRecoveryCodecProvider.class)) {
      if (provider instanceof MixedHiveTaskRecoveryCodecProvider) {
        foundCodecProvider = true;
      }
    }
    assertTrue(
        "ServiceLoader must discover MixedHiveTaskRecoveryCodecProvider", foundCodecProvider);

    boolean foundHiveExtension = false;
    for (MixedHiveExtension ext : ServiceLoader.load(MixedHiveExtension.class)) {
      if (ext instanceof MixedHiveExtensionImpl) {
        foundHiveExtension = true;
      }
    }
    assertTrue("ServiceLoader must discover MixedHiveExtensionImpl", foundHiveExtension);

    HiveCatalogTestHelper catalogHelper =
        new HiveCatalogTestHelper(TableFormat.MIXED_HIVE, TEST_HMS.getHiveConf());
    String warehouse = tempFolder.newFolder("mixed_hive_codec_wh").getPath();
    CatalogMeta catalogMeta = catalogHelper.buildCatalogMeta(warehouse);
    MixedHiveCatalog catalog = new MixedHiveCatalog();
    catalog.initialize(
        catalogMeta.getCatalogName(),
        catalogMeta.getCatalogProperties(),
        CatalogUtil.buildMetaStore(catalogMeta));
    createDatabaseIfNeeded("codec_db");

    HiveTableTestHelper unkeyedHelper = new HiveTableTestHelper(false, true);
    MixedTable unkeyedHiveTable =
        createMixedHiveTable(
            catalog,
            TableIdentifier.of(catalogMeta.getCatalogName(), "codec_db", "unkeyed_hive_tbl"),
            unkeyedHelper,
            unkeyedHelper.tableProperties());

    HiveTableTestHelper keyedHelper = new HiveTableTestHelper(true, true);
    MixedTable keyedHiveTable =
        createMixedHiveTable(
            catalog,
            TableIdentifier.of(catalogMeta.getCatalogName(), "codec_db", "keyed_hive_tbl"),
            keyedHelper,
            keyedHelper.tableProperties());

    List<Record> unkeyedRecords =
        Lists.newArrayList(
            unkeyedHelper.generateTestRecord(1, "alice", 0L, "2022-01-01T12:00:00"),
            unkeyedHelper.generateTestRecord(2, "bob", 0L, "2022-01-02T12:00:00"));
    List<DataFile> unkeyedFiles =
        HiveDataTestHelpers.writerOf(unkeyedHiveTable).transactionId(1L).writeHive(unkeyedRecords);
    OverwriteFiles unkeyedOverwrite = unkeyedHiveTable.asUnkeyedTable().newOverwrite();
    unkeyedFiles.forEach(unkeyedOverwrite::addFile);
    unkeyedOverwrite.commit();

    List<Record> keyedRecords =
        Lists.newArrayList(keyedHelper.generateTestRecord(10, "carol", 0L, "2022-01-03T12:00:00"));
    List<DataFile> keyedFiles =
        HiveDataTestHelpers.writerOf(keyedHiveTable).transactionId(2L).writeHive(keyedRecords);
    OverwriteFiles keyedOverwrite = keyedHiveTable.asKeyedTable().baseTable().newOverwrite();
    keyedFiles.forEach(keyedOverwrite::addFile);
    keyedOverwrite.commit();

    MixedHiveTaskRecoveryCodecProvider provider = new MixedHiveTaskRecoveryCodecProvider();
    assertTrue(provider.allowsLegacyMissingFactory(TableFormat.MIXED_HIVE));
    assertEquals(
        MixedHiveRewriteExecutorFactory.class.getName(),
        provider.legacyDefaultExecutorFactory(TableFormat.MIXED_HIVE).get());
    TaskRecoveryCodec codec =
        provider.codecsByExecutorFactory().get(MixedHiveRewriteExecutorFactory.class.getName());
    assertNotNull(codec);

    RewriteFilesInput unkeyedInput =
        new RewriteFilesInput(
            unkeyedFiles.toArray(new DataFile[0]),
            new DataFile[0],
            new ContentFile<?>[0],
            new ContentFile<?>[0],
            unkeyedHiveTable);
    RewriteFilesOutput unkeyedOutput =
        new RewriteFilesOutput(
            unkeyedFiles.toArray(new DataFile[0]), new DeleteFile[0], Collections.emptyMap());
    RewriteStageTask unkeyedTask =
        new RewriteStageTask(1L, "op_time_day=2022-01-01", unkeyedInput, Collections.emptyMap());
    unkeyedTask.setOutputBytes(SerializationUtil.simpleSerialize(unkeyedOutput).array());

    assertAllSerializedClassesAllowed(codec, unkeyedInput);
    assertAllSerializedClassesAllowed(codec, unkeyedTask.getOutput());

    DataFile[] keyedBaseFiles =
        keyedFiles.stream().map(DefaultKeyedFile::parseBase).toArray(DataFile[]::new);
    RewriteFilesInput keyedInput =
        new RewriteFilesInput(
            keyedBaseFiles,
            new DataFile[0],
            new ContentFile<?>[0],
            new ContentFile<?>[0],
            keyedHiveTable);
    assertAllSerializedClassesAllowed(codec, keyedInput);
    assertRejectsDisallowedPayload(codec, new PriorityQueue<>(Arrays.asList("x", "y")));

    // Validate mixedTables cleanup helper
    UnkeyedTable unkeyedBase = unkeyedHiveTable.asUnkeyedTable();
    KeyedTable keyedBase = keyedHiveTable.asKeyedTable();
    assertNotNull(unkeyedBase);
    assertNotNull(keyedBase);
  }

  @Test
  public void testSyncHiveMetadataIdempotentlyReconcilesDroppedHmsPartition() throws Exception {
    HiveCatalogTestHelper catalogHelper =
        new HiveCatalogTestHelper(TableFormat.MIXED_HIVE, TEST_HMS.getHiveConf());
    String warehouse = tempFolder.newFolder("mixed_hive_sync_wh").getPath();
    CatalogMeta catalogMeta = catalogHelper.buildCatalogMeta(warehouse);
    MixedHiveCatalog catalog = new MixedHiveCatalog();
    catalog.initialize(
        catalogMeta.getCatalogName(),
        catalogMeta.getCatalogProperties(),
        CatalogUtil.buildMetaStore(catalogMeta));
    createDatabaseIfNeeded("sync_db");

    HiveTableTestHelper tableHelper = new HiveTableTestHelper(true, true);
    Map<String, String> props = new HashMap<>(tableHelper.tableProperties());
    props.put(HiveTableProperties.AUTO_SYNC_HIVE_DATA_WRITE, "false");
    MixedTable mixedTable =
        createMixedHiveTable(
            catalog,
            TableIdentifier.of(catalogMeta.getCatalogName(), "sync_db", "sync_hive_tbl"),
            tableHelper,
            props);

    List<Record> records =
        Lists.newArrayList(
            tableHelper.generateTestRecord(1, "dave", 0L, "2022-02-01T12:00:00"),
            tableHelper.generateTestRecord(2, "eve", 0L, "2022-02-02T12:00:00"));
    List<DataFile> written =
        HiveDataTestHelpers.writerOf(mixedTable).transactionId(3L).writeHive(records);
    OverwriteFiles overwrite = mixedTable.asKeyedTable().baseTable().newOverwrite();
    written.forEach(overwrite::addFile);
    overwrite.commit();

    // Simulate missing/drifted Hive partition metadata in HMS while Iceberg base snapshot already
    // contains the committed files.
    List<Partition> initialPartitions =
        TEST_HMS.getHiveClient().listPartitions("sync_db", "sync_hive_tbl", (short) -1);
    for (Partition partition : initialPartitions) {
      TEST_HMS
          .getHiveClient()
          .dropPartition("sync_db", "sync_hive_tbl", partition.getValues(), false);
    }
    assertTrue(
        TEST_HMS.getHiveClient().listPartitions("sync_db", "sync_hive_tbl", (short) -1).isEmpty());

    assertTrue(MixedHiveExtensionLoader.require().isHiveTable(mixedTable));
    MixedHiveExtensionLoader.syncHiveMetadataIdempotently(mixedTable);
    MixedHiveExtensionLoader.syncHiveMetadataIdempotently(mixedTable);

    List<Partition> syncedPartitions =
        TEST_HMS.getHiveClient().listPartitions("sync_db", "sync_hive_tbl", (short) -1);
    assertFalse(
        "syncHiveMetadataIdempotently must restore committed Iceberg partitions in HMS",
        syncedPartitions.isEmpty());
    assertTrue(mixedTable instanceof SupportHive);
  }

  @Test
  public void testMixedCommitPublicationProbeConvergesHmsAndFailsClosedOnHmsFailure()
      throws Exception {
    HiveCatalogTestHelper catalogHelper =
        new HiveCatalogTestHelper(TableFormat.MIXED_HIVE, TEST_HMS.getHiveConf());
    String warehouse = tempFolder.newFolder("mixed_hive_probe_wh").getPath();
    CatalogMeta catalogMeta = catalogHelper.buildCatalogMeta(warehouse);
    MixedHiveCatalog catalog = new MixedHiveCatalog();
    catalog.initialize(
        catalogMeta.getCatalogName(),
        catalogMeta.getCatalogProperties(),
        CatalogUtil.buildMetaStore(catalogMeta));
    createDatabaseIfNeeded("probe_sync_db");

    HiveTableTestHelper tableHelper = new HiveTableTestHelper(true, true);
    Map<String, String> props = new HashMap<>(tableHelper.tableProperties());
    props.put(HiveTableProperties.AUTO_SYNC_HIVE_DATA_WRITE, "false");
    MixedTable mixedTable =
        createMixedHiveTable(
            catalog,
            TableIdentifier.of(catalogMeta.getCatalogName(), "probe_sync_db", "probe_hive_tbl"),
            tableHelper,
            props);

    long processId = 601L;
    String commitToken = CommitReceipt.defaultCommitToken(processId);
    List<Record> records =
        Lists.newArrayList(
            tableHelper.generateTestRecord(1, "frank", 0L, "2022-03-01T12:00:00"),
            tableHelper.generateTestRecord(2, "grace", 0L, "2022-03-02T12:00:00"));
    List<DataFile> written =
        HiveDataTestHelpers.writerOf(mixedTable).transactionId(4L).writeHive(records);
    OverwriteFiles overwrite = mixedTable.asKeyedTable().baseTable().newOverwrite();
    written.forEach(overwrite::addFile);
    overwrite.set(MixedCommitPublicationProbe.PROCESS_ID_SUMMARY_KEY, Long.toString(processId));
    overwrite.set(MixedCommitPublicationProbe.COMMIT_TOKEN_SUMMARY_KEY, commitToken);
    overwrite.commit();

    // Simulate crash between Iceberg commit and HMS partition registration.
    List<Partition> initialPartitions =
        TEST_HMS.getHiveClient().listPartitions("probe_sync_db", "probe_hive_tbl", (short) -1);
    assertFalse(initialPartitions.isEmpty());
    for (Partition partition : initialPartitions) {
      TEST_HMS
          .getHiveClient()
          .dropPartition("probe_sync_db", "probe_hive_tbl", partition.getValues(), false);
    }
    assertTrue(
        TEST_HMS
            .getHiveClient()
            .listPartitions("probe_sync_db", "probe_hive_tbl", (short) -1)
            .isEmpty());

    MixedCommitPublicationProbe probe = new MixedCommitPublicationProbe();
    CommitReceipt receipt = CommitReceipt.unbound().markInFlight(processId, 1L, commitToken, 1000L);
    org.apache.amoro.formats.mixed.MixedTable amoroWrapped =
        new org.apache.amoro.formats.mixed.MixedTable(mixedTable, TableFormat.MIXED_HIVE);

    // Probing PUBLISHED Iceberg snapshot must converge HMS partitions BEFORE returning PUBLISHED.
    assertEquals(CommitPublicationProbe.ProbeOutcome.PUBLISHED, probe.probe(amoroWrapped, receipt));
    List<Partition> convergedPartitions =
        TEST_HMS.getHiveClient().listPartitions("probe_sync_db", "probe_hive_tbl", (short) -1);
    assertFalse(
        "MixedCommitPublicationProbe must converge HMS metadata before returning PUBLISHED",
        convergedPartitions.isEmpty());

    // Transient HMS unavailability after Iceberg publish must fail closed to INDETERMINATE.
    KeyedHiveTable failingHiveTable = Mockito.spy((KeyedHiveTable) mixedTable);
    HMSClientPool unreachableHms = Mockito.mock(HMSClientPool.class);
    Mockito.when(unreachableHms.run(ArgumentMatchers.any()))
        .thenThrow(new TException("Simulated HMS outage"));
    Mockito.when(failingHiveTable.getHMSClient()).thenReturn(unreachableHms);
    org.apache.amoro.formats.mixed.MixedTable brokenWrapped =
        new org.apache.amoro.formats.mixed.MixedTable(failingHiveTable, TableFormat.MIXED_HIVE);
    assertEquals(
        CommitPublicationProbe.ProbeOutcome.INDETERMINATE, probe.probe(brokenWrapped, receipt));
  }

  private static MixedTable createMixedHiveTable(
      MixedHiveCatalog catalog,
      TableIdentifier id,
      HiveTableTestHelper helper,
      Map<String, String> properties) {
    TableBuilder builder =
        catalog.newTableBuilder(id, helper.tableSchema()).withProperties(properties);
    if (helper.primaryKeySpec() != null && helper.primaryKeySpec().primaryKeyExisted()) {
      builder.withPrimaryKeySpec(helper.primaryKeySpec());
    }
    if (helper.partitionSpec() != null && helper.partitionSpec().isPartitioned()) {
      builder.withPartitionSpec(helper.partitionSpec());
    }
    return builder.create();
  }

  private static void createDatabaseIfNeeded(String dbName) throws Exception {
    try {
      Database db = new Database();
      db.setName(dbName);
      TEST_HMS.getHiveClient().createDatabase(db);
    } catch (Exception ignored) {
      // Already exists on shared TestHMS instance.
    }
  }

  private static void assertAllSerializedClassesAllowed(TaskRecoveryCodec codec, Object payload)
      throws Exception {
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(bos);
        ObjectOutputStream oos = new ObjectOutputStream(gzip)) {
      oos.writeObject(payload);
    }
    List<String> disallowed = new ArrayList<>();
    try (GZIPInputStream gunzip = new GZIPInputStream(new ByteArrayInputStream(bos.toByteArray()));
        ObjectInputStream ois =
            new ObjectInputStream(gunzip) {
              @Override
              protected Class<?> resolveClass(ObjectStreamClass desc)
                  throws IOException, ClassNotFoundException {
                String className = desc.getName();
                if (!codec.isClassAllowed(className)) {
                  disallowed.add(className);
                }
                return super.resolveClass(desc);
              }
            }) {
      assertNotNull(ois.readObject());
    }
    assertTrue(
        "Missing serialized classes from Mixed-Hive TaskRecoveryCodec allowlist: " + disallowed,
        disallowed.isEmpty());
  }

  private static void assertRejectsDisallowedPayload(TaskRecoveryCodec codec, Object payload)
      throws Exception {
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(bos);
        ObjectOutputStream oos = new ObjectOutputStream(gzip)) {
      oos.writeObject(payload);
    }
    assertThrows(
        InvalidClassException.class,
        () -> {
          try (GZIPInputStream gunzip =
                  new GZIPInputStream(new ByteArrayInputStream(bos.toByteArray()));
              ObjectInputStream ois =
                  new ObjectInputStream(gunzip) {
                    @Override
                    protected Class<?> resolveClass(ObjectStreamClass desc)
                        throws IOException, ClassNotFoundException {
                      if (!codec.isClassAllowed(desc.getName())) {
                        throw new InvalidClassException(desc.getName(), "Denied");
                      }
                      return super.resolveClass(desc);
                    }
                  }) {
            ois.readObject();
          }
        });
  }
}
