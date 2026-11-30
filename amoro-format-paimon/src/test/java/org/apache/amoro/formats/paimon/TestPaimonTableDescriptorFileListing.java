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

package org.apache.amoro.formats.paimon;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.table.descriptor.PartitionBaseInfo;
import org.apache.amoro.table.descriptor.PartitionFileBaseInfo;
import org.apache.amoro.table.descriptor.SnapshotReadException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.FileStore;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.ManifestsReader;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Filter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.file.Path;
import java.security.PrivilegedAction;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Locks the Paimon Files-query correctness/performance fix in {@link PaimonTableDescriptor}.
 *
 * <p>Covers the contracts in the spec §9.1:
 *
 * <ul>
 *   <li>Canonical single-slash partition identifiers (single field, multi field, non-partitioned).
 *   <li>Legacy double-slash request input resolves to the same files as the canonical form.
 *   <li>Malformed / missing-field / non-numeric-bucket input returns an empty list without falling
 *       back to a full-table scan.
 *   <li>Append-only and primary-key tables scope the file list to the requested partition/bucket,
 *       preserving {@code plan().files(FileKind.ADD)} (whole-bucket, DELETE-excluded) semantics.
 *   <li>{@code commitId} is {@code null}, {@code commitTime} equals {@code
 *       creationTime().getMillisecond()} with no offset, and the physical {@code path} stays a
 *       single-slash Paimon path.
 *   <li>The file query runs exactly one current Scan and never touches the snapshot history.
 *   <li>{@code getSnapshotDetail} (BASE_FILE) shares the canonical-partition helper.
 * </ul>
 *
 * <p>Correctness cases build a real Paimon table on a temp warehouse via {@link
 * PaimonCatalogFactory}; bucketing is hash-fixed (a {@code bucket-key} plus {@code bucket=N}), so
 * tests discover the actual partition/bucket identifiers from {@code getTablePartitions} rather
 * than assuming a bucket number. The interaction-contract case uses Mockito to assert call counts
 * on a mocked store, which is the right tool for "did not invoke" assertions.
 */
class TestPaimonTableDescriptorFileListing {

  private static final String DB = "files_db";
  private static final Pattern CANONICAL_ID =
      Pattern.compile(".*/bucket-(-?\\d+)$|bucket-(-?\\d+)$");

  @TempDir Path warehouse;
  private Catalog catalog;
  private PaimonTableDescriptor descriptor;

  @BeforeEach
  void setUp() throws Exception {
    Map<String, String> props = new HashMap<>();
    props.put(CatalogOptions.WAREHOUSE.key(), warehouse.toUri().toString());
    catalog = PaimonCatalogFactory.paimonCatalog(props, new Configuration());
    catalog.createDatabase(DB, true);
    descriptor = new PaimonTableDescriptor();
  }

  // ---- helpers ----------------------------------------------------------

  private FileStoreTable createTable(String name, Schema schema) throws Exception {
    Identifier id = Identifier.create(DB, name);
    catalog.createTable(id, schema, true);
    return (FileStoreTable) catalog.getTable(id);
  }

  /** Append-only, single STRING partition {@code dt}, hash-fixed 2 buckets on {@code id}. */
  private static Schema appendSchema() {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("dt", DataTypes.STRING())
        .partitionKeys("dt")
        .option("bucket", "2")
        .option("bucket-key", "id")
        .build();
  }

  private static Schema pkSchema() {
    return Schema.newBuilder()
        .column("id", DataTypes.INT())
        .column("v", DataTypes.INT())
        .column("dt", DataTypes.STRING())
        .primaryKey("id")
        .partitionKeys("dt")
        .option("bucket", "2")
        .build();
  }

  /**
   * Writes rows in one commit; buckets are auto-assigned (hash-fixed append or primary-key hash).
   */
  private void writeRows(FileStoreTable table, GenericRow... rows) throws Exception {
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    try (BatchTableWrite write = builder.newWrite()) {
      for (GenericRow row : rows) {
        write.write(row);
      }
      List<CommitMessage> messages = write.prepareCommit();
      try (BatchTableCommit commit = builder.newCommit()) {
        commit.commit(messages);
      }
    }
  }

  private static GenericRow row(int id, String dt) {
    return GenericRow.of(id, BinaryString.fromString(dt));
  }

  private static GenericRow pkRow(int id, int v, String dt) {
    return GenericRow.of(id, v, BinaryString.fromString(dt));
  }

  /**
   * Wraps a real FileStoreTable in a lightweight AmoroTable; doAs then runs the callable inline.
   */
  private static AmoroTable<?> wrap(FileStoreTable table) {
    AmoroTable<?> amoroTable = mock(AmoroTable.class);
    when(((AmoroTable) amoroTable).originalTable()).thenReturn(table);
    when(amoroTable.id())
        .thenReturn(org.apache.amoro.table.TableIdentifier.of("catalog", DB, "table"));
    when(amoroTable.format()).thenReturn(org.apache.amoro.TableFormat.PAIMON);
    return amoroTable;
  }

  /** Mirrors {@code PaimonTableDescriptor#fullFilePath} so test paths line up with output paths. */
  private static String fullPath(FileStore<?> store, ManifestEntry e) {
    return store
        .pathFactory()
        .createDataFilePathFactory(e.partition(), e.bucket())
        .toPath(e.file())
        .toString();
  }

  /** Mirrors {@code canonicalPartitionBucket} for ground-truth comparisons. */
  private static String canonical(FileStore<?> store, ManifestEntry e) {
    String s = store.pathFactory().getPartitionString(e.partition());
    String base = s.isEmpty() ? "" : s.substring(0, s.length() - 1);
    return base.isEmpty() ? "bucket-" + e.bucket() : base + "/bucket-" + e.bucket();
  }

  private static Map<String, Long> rawAddCountsByPartition(FileStore<?> store) {
    Map<String, Long> counts = new HashMap<>();
    for (ManifestEntry e : store.newScan().plan().files(FileKind.ADD)) {
      counts.merge(canonical(store, e), 1L, Long::sum);
    }
    return counts;
  }

  private static long creationMillisForPath(FileStore<?> store, String path) {
    for (ManifestEntry e : store.newScan().plan().files(FileKind.ADD)) {
      if (fullPath(store, e).equals(path)) {
        return e.file().creationTime().getMillisecond();
      }
    }
    throw new AssertionError("no raw ADD entry for path " + path);
  }

  /**
   * Builds the legacy double-slash variant of a canonical id by inserting one extra {@code /} right
   * before the {@code /bucket-} separator. The canonical id has exactly one such separator.
   */
  private static String legacyDoubleSlash(String canonicalId) {
    int i = canonicalId.lastIndexOf("/bucket-");
    return canonicalId.substring(0, i) + "/" + canonicalId.substring(i);
  }

  private static void assertCanonical(String id) {
    assertNotNull(id);
    assertFalse(id.contains("//"), "partition id must not contain '//': " + id);
    Matcher m = CANONICAL_ID.matcher(id);
    assertTrue(m.matches(), "partition id must be canonical (<part>/bucket-N or bucket-N): " + id);
  }

  // ---- T1: single-field canonical partition list -----------------------

  @Test
  void missingManifestMetricsDoNotHideSchemaAndHealthPage() throws Exception {
    FileStoreTable table = createTable("missing_metrics", appendSchema());
    writeRows(table, row(1, "2026-09-16"));
    table.fileIO().delete(new org.apache.paimon.fs.Path(table.location(), "manifest"), true);
    org.apache.amoro.table.descriptor.ServerTableMeta detail =
        descriptor.getTableDetail(wrap(table));
    assertNull(detail.getTableSummary().getFile());
    assertNull(detail.getBaseMetrics().get("fileCount"));
    assertFalse(detail.getSchema().isEmpty());
  }

  @Test
  void partitionListUsesCanonicalSingleSlashIdentifier() throws Exception {
    FileStoreTable table = createTable("tpart", appendSchema());
    writeRows(
        table,
        row(1, "2026-01-22"),
        row(2, "2026-01-22"),
        row(3, "2026-01-22"),
        row(4, "2026-01-23"),
        row(5, "2026-01-23"),
        row(6, "2026-01-23"));

    List<PartitionBaseInfo> parts = descriptor.getTablePartitions(wrap(table));

    // T1: every id is canonical, and counts match the raw current-ADD scan (ground truth).
    Map<String, Long> raw = rawAddCountsByPartition(table.store());
    assertFalse(parts.isEmpty());
    parts.forEach(
        p -> {
          assertCanonical(p.getPartition());
          assertTrue(p.getPartition().startsWith("dt=2026-01-2"), p.getPartition());
          assertEquals(raw.get(p.getPartition()), p.getFileCount());
        });
    // two distinct dt partitions were written (bucket dimension is separate, so count dt values)
    java.util.Set<String> dtValues =
        parts.stream()
            .map(p -> p.getPartition().replaceAll("/bucket-.*$", ""))
            .collect(java.util.stream.Collectors.toSet());
    assertTrue(dtValues.contains("dt=2026-01-22"), dtValues.toString());
    assertTrue(dtValues.contains("dt=2026-01-23"), dtValues.toString());
  }

  // ---- T2: multi-field partition keeps Paimon field order ---------------

  @Test
  void multiFieldPartitionKeepsPaimonFieldOrder() throws Exception {
    FileStoreTable table =
        createTable(
            "tmulti",
            Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("dt", DataTypes.STRING())
                .column("region", DataTypes.STRING())
                .partitionKeys("dt", "region")
                .option("bucket", "2")
                .option("bucket-key", "id")
                .build());
    writeRows(
        table,
        GenericRow.of(1, BinaryString.fromString("2026-01-22"), BinaryString.fromString("us")),
        GenericRow.of(2, BinaryString.fromString("2026-01-22"), BinaryString.fromString("us")));

    List<PartitionBaseInfo> parts = descriptor.getTablePartitions(wrap(table));
    assertFalse(parts.isEmpty());
    parts.forEach(
        p -> {
          assertCanonical(p.getPartition());
          // Paimon field order is dt then region
          assertTrue(p.getPartition().startsWith("dt=2026-01-22/region=us/"), p.getPartition());
        });
  }

  // ---- T3: non-partitioned table -> bucket-N, no leading slash ----------

  @Test
  void nonPartitionedTableHasBucketOnlyIdentifier() throws Exception {
    FileStoreTable table =
        createTable(
            "tnopart",
            Schema.newBuilder()
                .column("id", DataTypes.INT())
                .option("bucket", "2")
                .option("bucket-key", "id")
                .build());
    writeRows(
        table,
        GenericRow.of(1),
        GenericRow.of(2),
        GenericRow.of(3),
        GenericRow.of(4),
        GenericRow.of(5));

    List<PartitionBaseInfo> parts = descriptor.getTablePartitions(wrap(table));
    assertFalse(parts.isEmpty());
    parts.forEach(
        p -> {
          // non-partitioned: no partition fields, no leading slash, no double slash
          assertFalse(p.getPartition().startsWith("/"), "no leading slash: " + p.getPartition());
          assertFalse(p.getPartition().contains("dt="), p.getPartition());
          assertTrue(p.getPartition().matches("bucket-\\d+"), p.getPartition());
        });
  }

  // ---- T4: legacy double-slash input resolves same as canonical --------

  @Test
  void legacyDoubleSlashInputResolvesSameAsCanonical() throws Exception {
    FileStoreTable table = createTable("tpart4", appendSchema());
    writeRows(table, row(1, "2026-01-22"), row(2, "2026-01-23"));

    String target = descriptor.getTablePartitions(wrap(table)).get(0).getPartition();
    assertCanonical(target);

    List<PartitionFileBaseInfo> fromNew = descriptor.getTableFiles(wrap(table), target, 0);
    List<PartitionFileBaseInfo> fromOld =
        descriptor.getTableFiles(wrap(table), legacyDoubleSlash(target), 0);

    assertEquals(fromNew.size(), fromOld.size());
    assertTrue(fromNew.size() >= 1);
    assertEquals(target, fromNew.get(0).getPartition());
    assertEquals(target, fromOld.get(0).getPartition());
    assertEquals(fromNew.get(0).getPath(), fromOld.get(0).getPath());
  }

  // ---- T5: malformed input -> empty list, no full-table scan -----------

  @Test
  void malformedInputReturnsEmptyWithoutFullTableScan() throws Exception {
    FileStoreTable table = createTable("tpart5", appendSchema());
    writeRows(table, row(1, "2026-01-22")); // table has a real file -> a fallback would return it
    AmoroTable<?> amoroTable = wrap(table);

    assertTrue(descriptor.getTableFiles(amoroTable, "garbage", 0).isEmpty());
    assertTrue(descriptor.getTableFiles(amoroTable, "bucket-0", 0).isEmpty());
    assertTrue(descriptor.getTableFiles(amoroTable, "dt=2026-01-22/bucket-x", 0).isEmpty());
    assertTrue(descriptor.getTableFiles(amoroTable, "unknown=1/bucket-0", 0).isEmpty());
    assertTrue(descriptor.getTableFiles(amoroTable, null, 0).isEmpty());
  }

  // ---- T6: append-only scoped to target partition/bucket ---------------

  @Test
  void appendOnlyFilesScopedToTargetPartitionBucket() throws Exception {
    FileStoreTable table = createTable("tpart6", appendSchema());
    writeRows(
        table,
        row(1, "2026-01-22"),
        row(2, "2026-01-22"),
        row(3, "2026-01-22"),
        row(4, "2026-01-23"),
        row(5, "2026-01-23"));

    List<PartitionBaseInfo> parts = descriptor.getTablePartitions(wrap(table));
    Map<String, Long> raw = rawAddCountsByPartition(table.store());
    assertFalse(parts.isEmpty());

    for (PartitionBaseInfo p : parts) {
      List<PartitionFileBaseInfo> files =
          descriptor.getTableFiles(wrap(table), p.getPartition(), 0);
      // scoped to exactly this partition/bucket, matching the raw ADD count
      assertEquals(raw.get(p.getPartition()).intValue(), files.size());
      files.forEach(
          f -> {
            assertEquals(p.getPartition(), f.getPartition());
            assertFalse(f.getPath().contains("//"), f.getPath());
          });
    }
  }

  // ---- T7/T8/T9: primary-key scoping, whole-bucket, DELETE excluded ----

  @Test
  void primaryKeyFilesScopedToTargetAndDeleteFilesExcluded() throws Exception {
    FileStoreTable table = createTable("tpk", pkSchema());
    // spread across partitions/buckets; then an in-place update of one primary key
    writeRows(table, pkRow(1, 10, "A"), pkRow(2, 20, "A"), pkRow(3, 30, "B"), pkRow(4, 40, "B"));
    writeRows(table, pkRow(1, 99, "A")); // update pk=1 -> a DELETE of the old version is produced

    List<PartitionBaseInfo> parts = descriptor.getTablePartitions(wrap(table));
    Map<String, Long> raw = rawAddCountsByPartition(table.store());
    assertFalse(parts.isEmpty());

    for (PartitionBaseInfo p : parts) {
      List<PartitionFileBaseInfo> files =
          descriptor.getTableFiles(wrap(table), p.getPartition(), 0);
      // T7/T8: whole-bucket, scoped to exactly this partition/bucket; T9: DELETE files excluded
      // (both sides use plan().files(FileKind.ADD), so the listing matches the raw ADD count).
      assertEquals(raw.get(p.getPartition()), (long) p.getFileCount());
      assertEquals(raw.get(p.getPartition()).intValue(), files.size());
      files.forEach(f -> assertEquals(p.getPartition(), f.getPartition()));
    }
  }

  // ---- T10/T11/T12/T15: commitId null, commitTime raw epoch, path clean --

  @Test
  void commitIdIsNullAndCommitTimeIsRawCreationMillis() throws Exception {
    FileStoreTable table = createTable("tpart10", appendSchema());
    writeRows(table, row(1, "2026-01-22"));

    List<PartitionBaseInfo> parts = descriptor.getTablePartitions(wrap(table));
    assertEquals(1, parts.size());
    String target = parts.get(0).getPartition();

    List<PartitionFileBaseInfo> files = descriptor.getTableFiles(wrap(table), target, 0);
    assertEquals(1, files.size());
    PartitionFileBaseInfo f = files.get(0);

    // T10: commitId null, fileType intact
    assertNull(f.getCommitId(), "commitId must be null");
    assertEquals("INSERT_FILE", f.getFileType());
    // T11/T12: commitTime is creationTime().getMillisecond() verbatim, no timezone offset
    assertEquals(creationMillisForPath(table.store(), f.getPath()), f.getCommitTime().longValue());
    assertNotNull(f.getCommitTime());
    // T15: path stays single-slash
    assertFalse(f.getPath().contains("//"), f.getPath());
  }

  // ---- T13: single current scan, no snapshot history -------------------

  @Test
  void fileListingRunsSingleCurrentScanWithoutHistory() {
    // Interaction contract: a valid partition/bucket triggers exactly one Scan and never touches
    // the snapshot history (snapshotManager). The parse path runs for real against a real RowType,
    // so this also exercises convertSpecToInternalRow end-to-end.
    FileStoreTable table = mock(FileStoreTable.class);
    FileStore<?> store = mock(FileStore.class);
    FileStoreScan scan = mock(FileStoreScan.class);

    when(table.partitionKeys()).thenReturn(Collections.singletonList("dt"));
    // doReturn avoids the FileStore<?> capture-of-? mismatch that when().thenReturn() rejects.
    doReturn(store).when(table).store();
    when(store.partitionType())
        .thenReturn(RowType.builder().field("dt", DataTypes.STRING()).build());
    CoreOptions options = mock(CoreOptions.class);
    when(options.partitionDefaultName()).thenReturn("__DEFAULT__");
    when(store.options()).thenReturn(options);
    when(store.newScan()).thenReturn(scan);
    when(scan.withPartitionBucket(any(), anyInt())).thenReturn(scan);
    setManifests(scan, Collections.emptyList());

    AmoroTable<?> amoroTable = mock(AmoroTable.class);
    when(((AmoroTable) amoroTable).originalTable()).thenReturn(table);
    when(amoroTable.format()).thenReturn(org.apache.amoro.TableFormat.PAIMON);

    List<PartitionFileBaseInfo> files =
        descriptor.getTableFiles(amoroTable, "dt=2026-01-22/bucket-0", 0);

    assertTrue(files.isEmpty());
    verify(store, times(1)).newScan();
    verify(scan.manifestsReader()).read(null, ScanMode.ALL);
    verify(scan, never()).readManifest(any());
    verify(scan, never()).plan();
    verify(store, never()).snapshotManager();
  }

  // ---- T14: empty table ------------------------------------------------

  @Test
  void emptyTableReturnsEmptyPartitionsAndFiles() throws Exception {
    FileStoreTable table = createTable("tempty", appendSchema());
    // no writes -> no snapshot

    assertTrue(descriptor.getTablePartitions(wrap(table)).isEmpty());
    assertTrue(descriptor.getTableFiles(wrap(table), "dt=2026-01-22/bucket-0", 0).isEmpty());
  }

  // ---- T16: snapshot detail shares canonical partition helper ----------

  @Test
  void snapshotDetailUsesCanonicalPartition() throws Exception {
    FileStoreTable table = createTable("tpart16", appendSchema());
    writeRows(table, row(1, "2026-01-22"));
    long snapshotId = table.store().snapshotManager().latestSnapshot().id();

    List<PartitionFileBaseInfo> details =
        descriptor
            .getSnapshotDetailPage(wrap(table), String.valueOf(snapshotId), "main", 25, null)
            .getList();

    assertFalse(details.isEmpty());
    details.forEach(
        d -> {
          assertEquals("BASE_FILE", d.getFileType());
          assertNull(d.getCommitId());
          assertCanonical(d.getPartition());
        });
  }

  @Test
  void defaultPartitionListsAllPhysicalPartitionsSharingItsPath() throws Exception {
    String defaultPartition = "__MISSING__";
    FileStoreTable table =
        createTable(
            "tdefault_merge",
            Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("region", DataTypes.STRING())
                .column("dt", DataTypes.STRING())
                .partitionKeys("region", "dt")
                .option("partition.default-name", defaultPartition)
                .option("bucket", "1")
                .option("bucket-key", "id")
                .build());
    BinaryString region = BinaryString.fromString("a");
    writeRows(table, GenericRow.of(1, region, null));
    writeRows(table, GenericRow.of(2, region, BinaryString.fromString("   ")));
    writeRows(table, GenericRow.of(3, region, BinaryString.fromString(defaultPartition)));
    writeRows(table, GenericRow.of(6, region, BinaryString.fromString("\u2003")));
    writeRows(table, GenericRow.of(4, region, BinaryString.fromString("2026-01-22")));
    writeRows(table, GenericRow.of(5, BinaryString.fromString("b"), null));

    AmoroTable<?> amoro = wrap(table);
    String target = "region=a/dt=" + defaultPartition + "/bucket-0";
    PartitionBaseInfo partition =
        descriptor.getTablePartitions(amoro).stream()
            .filter(p -> p.getPartition().equals(target))
            .findFirst()
            .orElseThrow(AssertionError::new);
    List<PartitionFileBaseInfo> files = descriptor.getTableFiles(amoro, target, 0);
    assertEquals(4L, partition.getFileCount());
    assertEquals(4, files.size());
    assertEquals(partition.getFileSize(), files.stream().mapToLong(f -> f.getFileSize()).sum());
    assertTrue(files.stream().allMatch(file -> file.getPartition().equals(target)));
    assertEquals(4L, files.stream().map(PartitionFileBaseInfo::getPath).distinct().count());
  }

  @Test
  void timeDefaultPartitionIncludesFilesWithTruncatedPathPrecision() throws Exception {
    assertTemporalDefaultPartition(
        "time_default_alias", DataTypes.TIME(0), "00:00:01", 2000, 1000, 1123);
  }

  @Test
  void timestampDefaultPartitionMatchesPathsWithFractionalSeconds() throws Exception {
    assertTemporalDefaultPartition(
        "timestamp_default_alias",
        DataTypes.TIMESTAMP(0),
        "1970-01-01 00:00:01.123",
        Timestamp.fromEpochMillis(2000),
        Timestamp.fromEpochMillis(1123));
  }

  private void assertTemporalDefaultPartition(
      String name, DataType type, String defaultName, Object otherValue, Object... aliases)
      throws Exception {
    FileStoreTable table =
        createTable(
            name,
            Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("dt", type)
                .partitionKeys("dt")
                .option("partition.legacy-name", "false")
                .option("partition.default-name", defaultName)
                .option("bucket", "1")
                .option("bucket-key", "id")
                .build());
    writeRows(table, GenericRow.of(0, null));
    for (int i = 0; i < aliases.length; i++) {
      writeRows(table, GenericRow.of(i + 1, aliases[i]));
    }
    writeRows(table, GenericRow.of(aliases.length + 1, otherValue));

    FileStoreTable current = (FileStoreTable) catalog.getTable(Identifier.create(DB, name));
    AmoroTable<?> amoro = wrap(current);
    List<PartitionBaseInfo> partitions = descriptor.getTablePartitions(amoro);
    assertEquals(2, partitions.size());
    PartitionBaseInfo grouped =
        partitions.stream()
            .filter(partition -> partition.getFileCount() > 1)
            .findFirst()
            .orElseThrow(AssertionError::new);
    assertEquals(aliases.length + 1, grouped.getFileCount());
    List<PartitionFileBaseInfo> files = descriptor.getTableFiles(amoro, grouped.getPartition(), 0);
    assertEquals(grouped.getFileCount(), files.size());
    assertEquals(
        grouped.getFileSize(), files.stream().mapToLong(PartitionFileBaseInfo::getFileSize).sum());
  }

  @Test
  void integerDefaultPartitionPrunesUnrelatedManifestsAndPreservesLiteralAlias() throws Exception {
    assertIntegerDefaultPartitionPruning("t_int_null", "__DEFAULT_PARTITION__", 1);
    assertIntegerDefaultPartitionPruning("t_int_alias", "0", 2);
  }

  private void assertIntegerDefaultPartitionPruning(String name, String defaultName, int expected)
      throws Exception {
    FileStoreTable initial =
        createTable(
            name,
            Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("dt", DataTypes.INT())
                .partitionKeys("dt")
                .option("partition.default-name", defaultName)
                .option("bucket", "1")
                .option("bucket-key", "id")
                .build());
    writeRows(initial, GenericRow.of(-1, null));
    for (int i = 0; i < 4; i++) {
      writeRows(initial, GenericRow.of(i, i));
    }

    FileStoreTable raw = (FileStoreTable) catalog.getTable(Identifier.create(DB, name));
    FileStoreScan scan = raw.store().newScan();
    ManifestsReader reader = scan.manifestsReader();
    FileStore<?> store = spy(raw.store());
    doReturn(scan).when(store).newScan();
    FileStoreTable table = spy(raw);
    doReturn(store).when(table).store();
    assertEquals(
        expected,
        descriptor.getTableFiles(wrap(table), "dt=" + defaultName + "/bucket-0", 0).size());
    ManifestsReader.Result pruned = reader.read(null, ScanMode.ALL);
    assertEquals(5, pruned.allManifests.size());
    assertEquals(expected, pruned.filteredManifests.size());
  }

  @ParameterizedTest
  @CsvSource({"true, true", "true, false", "false, true", "false, false"})
  void deadlineStopsAfterAnEmptyManifestInEitherMergePhase(boolean files, boolean deletes) {
    FileStoreScan scan = mock(FileStoreScan.class);
    ManifestFileMeta first = manifest("first", deletes);
    ManifestFileMeta next = manifest("next", deletes);
    setManifests(scan, Arrays.asList(first, next));
    AtomicLong clock = new AtomicLong();
    ManifestFile reader = mock(ManifestFile.class);
    when(reader.read(eq("first"), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              clock.set(TimeUnit.SECONDS.toNanos(35));
              return Collections.emptyList();
            });

    AmoroTable<?> table = tableWithReader(scan, reader);
    PaimonTableDescriptor bounded =
        new PaimonTableDescriptor(
            () -> new PaimonSnapshotReadDeadline(clock::get, TimeUnit.SECONDS.toNanos(30)));
    SnapshotReadException failure =
        assertThrows(SnapshotReadException.class, () -> read(bounded, table, files));
    assertEquals(SnapshotReadException.Reason.TIMEOUT, failure.getReason());
    verify(reader).read(eq("first"), any(), any(), any(), any(), any());
    verify(reader, never()).read(eq("next"), any(), any(), any(), any(), any());
  }

  @ParameterizedTest
  @CsvSource({"true, 0", "false, 0", "true, 35", "false, 35"})
  void socketTimeoutUsesElapsedRequestBudgetAndPreservesThreadState(boolean files, int seconds) {
    FileStoreScan scan = mock(FileStoreScan.class);
    setManifests(scan, Collections.singletonList(manifest("file", false)));
    AtomicLong clock = new AtomicLong();
    ManifestFile reader = mock(ManifestFile.class);
    UncheckedIOException socketFailure =
        new UncheckedIOException(new SocketTimeoutException("FileIO socket timed out"));
    when(reader.read(any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              clock.set(TimeUnit.SECONDS.toNanos(seconds));
              throw socketFailure;
            });

    AmoroTable<?> table = tableWithReader(scan, reader);
    PaimonTableDescriptor bounded =
        new PaimonTableDescriptor(
            () -> new PaimonSnapshotReadDeadline(clock::get, TimeUnit.SECONDS.toNanos(30)));
    RuntimeException failure =
        assertThrows(RuntimeException.class, () -> read(bounded, table, files));
    if (seconds == 0) {
      assertSame(socketFailure, failure);
    } else {
      assertEquals(
          SnapshotReadException.Reason.TIMEOUT, ((SnapshotReadException) failure).getReason());
    }
    assertFalse(Thread.currentThread().isInterrupted());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void wrappedWorkerInterruptionWithNoInterruptBitRetainsTheCause(boolean files) {
    FileStoreScan scan = mock(FileStoreScan.class);
    setManifests(scan, Collections.singletonList(manifest("file", false)));
    ManifestFile reader = mock(ManifestFile.class);
    RuntimeException cause = new RuntimeException(new InterruptedException("FileIO interrupted"));
    when(reader.read(any(), any(), any(), any(), any(), any())).thenThrow(cause);
    AmoroTable<?> table = tableWithReader(scan, reader);
    SnapshotReadException failure =
        assertThrows(SnapshotReadException.class, () -> read(descriptor, table, files));
    assertEquals(SnapshotReadException.Reason.UNAVAILABLE, failure.getReason());
    assertSame(cause, failure.getCause());
    assertFalse(Thread.currentThread().isInterrupted());
  }

  @Test
  void manifestReadsRunConcurrentlyUnderRequestIdentityAndFilterKindBeforeDecoding() {
    FileStoreScan scan = mock(FileStoreScan.class);
    ManifestFileMeta first = manifest("first", false);
    ManifestFileMeta second = manifest("second", false);
    when(first.numDeletedFiles()).thenReturn(1L);
    when(second.numDeletedFiles()).thenReturn(1L);
    setManifests(scan, Arrays.asList(first, second));
    when(scan.parallelism()).thenReturn(2);
    ManifestFile reader = mock(ManifestFile.class);
    CountDownLatch deleteReaders = new CountDownLatch(2);
    CountDownLatch addReaders = new CountDownLatch(2);
    when(reader.read(any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              assertEquals("m07-catalog", UserGroupInformation.getCurrentUser().getShortUserName());
              Filter<InternalRow> beforeDecoding = invocation.getArgument(4);
              boolean readsAdd = beforeDecoding.test(GenericRow.of(2, FileKind.ADD.toByteValue()));
              boolean readsDelete =
                  beforeDecoding.test(GenericRow.of(2, FileKind.DELETE.toByteValue()));
              assertTrue(readsAdd ^ readsDelete);
              CountDownLatch readers = readsAdd ? addReaders : deleteReaders;
              readers.countDown();
              assertTrue(readers.await(5, TimeUnit.SECONDS), "expected two readers in the batch");
              return Collections.emptyList();
            });

    UserGroupInformation catalogUser = UserGroupInformation.createRemoteUser("m07-catalog");
    AmoroTable<?> table = tableWithReader(scan, reader);
    catalogUser.doAs(
        (PrivilegedAction<Void>)
            () -> {
              assertTrue(descriptor.getTablePartitions(table).isEmpty());
              return null;
            });
    verify(reader, times(4)).read(any(), any(), any(), any(), any(), any());
  }

  @Test
  void timedOutRequestCancelsRunningManifestReads() throws Exception {
    FileStoreScan scan = mock(FileStoreScan.class);
    setManifests(
        scan,
        Arrays.asList(
            manifest("first", false), manifest("second", false), manifest("next", false)));
    when(scan.parallelism()).thenReturn(2);
    ManifestFile reader = mock(ManifestFile.class);
    CountDownLatch started = new CountDownLatch(2);
    CountDownLatch interrupted = new CountDownLatch(2);
    when(reader.read(any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              started.countDown();
              try {
                new CountDownLatch(1).await(10, TimeUnit.SECONDS);
                throw new AssertionError("manifest read was not cancelled");
              } catch (InterruptedException e) {
                interrupted.countDown();
                throw new RuntimeException(e);
              }
            });

    AmoroTable<?> table = tableWithReader(scan, reader);
    PaimonTableDescriptor bounded =
        new PaimonTableDescriptor(
            () -> new PaimonSnapshotReadDeadline(System::nanoTime, TimeUnit.SECONDS.toNanos(1)));
    SnapshotReadException failure =
        assertThrows(SnapshotReadException.class, () -> bounded.getTablePartitions(table));
    assertEquals(SnapshotReadException.Reason.TIMEOUT, failure.getReason());
    assertEquals(0, started.getCount());
    assertTrue(interrupted.await(5, TimeUnit.SECONDS));
    verify(reader, never()).read(eq("next"), any(), any(), any(), any(), any());
    assertFalse(Thread.currentThread().isInterrupted());
  }

  private static ManifestFileMeta manifest(String name, boolean deletes) {
    ManifestFileMeta manifest = mock(ManifestFileMeta.class);
    when(manifest.fileName()).thenReturn(name);
    when(manifest.numAddedFiles()).thenReturn(deletes ? 0L : 1L);
    when(manifest.numDeletedFiles()).thenReturn(deletes ? 1L : 0L);
    return manifest;
  }

  private static void setManifests(FileStoreScan scan, List<ManifestFileMeta> files) {
    ManifestsReader reader = mock(ManifestsReader.class);
    when(scan.manifestsReader()).thenReturn(reader);
    when(scan.parallelism()).thenReturn(1);
    when(reader.read(null, ScanMode.ALL))
        .thenReturn(new ManifestsReader.Result(null, files, files));
  }

  private static AmoroTable<?> tableWithReader(FileStoreScan scan, ManifestFile reader) {
    FileStoreTable table = mock(FileStoreTable.class);
    FileStore<?> store = mock(FileStore.class);
    doReturn(store).when(table).store();
    when(store.newScan()).thenReturn(scan);
    ManifestFile.Factory factory = mock(ManifestFile.Factory.class);
    when(factory.create()).thenReturn(reader);
    when(store.manifestFileFactory()).thenReturn(factory);
    return wrap(table);
  }

  private static void read(PaimonTableDescriptor descriptor, AmoroTable<?> table, boolean files) {
    if (files) {
      descriptor.getTableFiles(table, null, 0);
    } else {
      descriptor.getTablePartitions(table);
    }
  }
}
