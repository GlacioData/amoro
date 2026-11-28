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

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.descriptor.DDLInfo;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataTypes;
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser$;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

class TestPaimonTableMetaExtract {

  @Test
  void ddlHistoryFollowsSchemaIdOrderWhenSchemasShareSameMillisecond(@TempDir Path dir)
      throws Exception {
    org.apache.paimon.fs.Path tablePath = new org.apache.paimon.fs.Path(dir.toUri());
    LocalFileIO localIo = LocalFileIO.create();
    SchemaManager writer = new SchemaManager(localIo, tablePath);
    writer.createTable(
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .option("path", tablePath.toString())
            .build());
    writer.commitChanges(SchemaChange.addColumn("new_col", DataTypes.INT()));
    writer.commitChanges(SchemaChange.renameColumn("new_col", "renamed_col"));

    // Force identical millisecond timestamps across schema-0, schema-1, and schema-2 to reproduce
    // sub-millisecond DDL bursts or clock skew deterministically.
    long sharedMillis = 1_700_000_000_000L;
    for (long id : Arrays.asList(0L, 1L, 2L)) {
      TableSchema existing = writer.schema(id);
      TableSchema tied =
          new TableSchema(
              existing.version(),
              existing.id(),
              existing.fields(),
              existing.highestFieldId(),
              existing.partitionKeys(),
              existing.primaryKeys(),
              existing.options(),
              existing.comment(),
              sharedMillis);
      localIo.overwriteFileUtf8(writer.toSchemaPath(id), tied.toString());
    }

    FileStoreTable table =
        FileStoreTableFactory.create(
            new ReverseSchemaListingFileIO(),
            tablePath,
            writer.schema(2L),
            CatalogEnvironment.empty());
    PaimonTable amoroTable = new PaimonTable(TableIdentifier.of("cat", "db", "test_table"), table);

    List<DDLInfo> operations = new PaimonTableDescriptor().getTableOperations(amoroTable);
    assertEquals(2, operations.size());
    assertTrue(
        operations
            .get(0)
            .getDdl()
            .equalsIgnoreCase("ALTER TABLE test_table ADD COLUMNS (new_col int)"),
        () -> "Unexpected first DDL: " + operations.get(0).getDdl());
    assertTrue(
        operations
            .get(1)
            .getDdl()
            .equalsIgnoreCase("ALTER TABLE test_table RENAME COLUMN new_col TO renamed_col"),
        () -> "Unexpected second DDL: " + operations.get(1).getDdl());
  }

  private static final class ReverseSchemaListingFileIO extends LocalFileIO {
    private static final long serialVersionUID = 1L;

    @Override
    public FileStatus[] listStatus(org.apache.paimon.fs.Path path) throws IOException {
      FileStatus[] statuses = super.listStatus(path);
      if (statuses != null && "schema".equals(path.getName())) {
        Arrays.sort(
            statuses,
            Comparator.comparing((FileStatus status) -> status.getPath().getName()).reversed());
      }
      return statuses;
    }
  }

  @Test
  void supportsAllPaimon142DataTypesAndPreservesRowFieldNullability(@TempDir Path dir)
      throws Exception {
    org.apache.paimon.types.RowType nestedRow =
        DataTypes.ROW(
            DataTypes.FIELD(10, "req", DataTypes.INT().notNull()),
            DataTypes.FIELD(11, "opt", DataTypes.STRING()));
    org.apache.spark.sql.types.StructType sparkStruct =
        PaimonTypeToSparkType.fromPaimonRowType(nestedRow);
    org.junit.jupiter.api.Assertions.assertFalse(sparkStruct.fields()[0].nullable());
    assertTrue(sparkStruct.fields()[1].nullable());

    assertEquals(
        new org.apache.spark.sql.types.CharType(10),
        PaimonTypeToSparkType.fromPaimonType(DataTypes.CHAR(10)));
    assertEquals(
        new org.apache.spark.sql.types.VarcharType(32),
        PaimonTypeToSparkType.fromPaimonType(DataTypes.VARCHAR(32)));
    assertEquals(
        org.apache.spark.sql.types.DataTypes.StringType,
        PaimonTypeToSparkType.fromPaimonType(DataTypes.STRING()));
    assertEquals(
        org.apache.spark.sql.types.DataTypes.IntegerType,
        PaimonTypeToSparkType.fromPaimonType(DataTypes.TIME(3)));
    assertEquals(
        org.apache.spark.sql.types.DataTypes.BinaryType,
        PaimonTypeToSparkType.fromPaimonType(new org.apache.paimon.types.BlobType()));
    assertEquals(
        org.apache.spark.sql.types.DataTypes.createArrayType(
            org.apache.spark.sql.types.DataTypes.FloatType, false),
        PaimonTypeToSparkType.fromPaimonType(
            new org.apache.paimon.types.VectorType(4, DataTypes.FLOAT().notNull())));
    org.apache.spark.sql.types.StructType variantStruct =
        (org.apache.spark.sql.types.StructType)
            PaimonTypeToSparkType.fromPaimonType(DataTypes.VARIANT());
    assertEquals(2, variantStruct.fields().length);
    assertEquals("value", variantStruct.fields()[0].name());
    org.junit.jupiter.api.Assertions.assertFalse(variantStruct.fields()[0].nullable());
    assertEquals("metadata", variantStruct.fields()[1].name());
    org.junit.jupiter.api.Assertions.assertFalse(variantStruct.fields()[1].nullable());

    // End-to-end table operations extraction with TIME and VARIANT columns.
    org.apache.paimon.fs.Path tablePath = new org.apache.paimon.fs.Path(dir.toUri());
    LocalFileIO localIo = LocalFileIO.create();
    SchemaManager writer = new SchemaManager(localIo, tablePath);
    writer.createTable(
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .column("tm", DataTypes.TIME(0))
            .option("path", tablePath.toString())
            .build());
    writer.commitChanges(SchemaChange.addColumn("var_col", DataTypes.VARIANT()));
    writer.commitChanges(SchemaChange.addColumn("tm3_col", DataTypes.TIME(3)));
    FileStoreTable table =
        FileStoreTableFactory.create(
            localIo, tablePath, writer.latest().get(), CatalogEnvironment.empty());
    List<DDLInfo> ops =
        new PaimonTableDescriptor()
            .getTableOperations(new PaimonTable(TableIdentifier.of("cat", "db", "t_types"), table));
    assertEquals(2, ops.size());
    assertTrue(
        ops.get(0).getDdl().toLowerCase().contains("var_col variant"),
        () -> "Unexpected variant DDL: " + ops.get(0).getDdl());
    assertTrue(
        ops.get(1).getDdl().toLowerCase().contains("tm3_col time(3)"),
        () -> "Unexpected time(3) DDL: " + ops.get(1).getDdl());
  }

  @Test
  void detectsLengthAndPrecisionDdlChangesAndNestedNullability(@TempDir Path dir) throws Exception {
    org.apache.paimon.fs.Path tablePath = new org.apache.paimon.fs.Path(dir.toUri());
    LocalFileIO localIo = LocalFileIO.create();
    SchemaManager writer = new SchemaManager(localIo, tablePath);
    writer.createTable(
        Schema.newBuilder()
            .column("c", DataTypes.CHAR(10))
            .column("v", DataTypes.VARCHAR(16))
            .column("ts", DataTypes.TIMESTAMP(3))
            .column("ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))
            .column("nested", DataTypes.ROW(DataTypes.FIELD(100, "sub", DataTypes.INT().notNull())))
            .column("arr", DataTypes.ARRAY(DataTypes.STRING().notNull()))
            .column("mp", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT().notNull()))
            .option("path", tablePath.toString())
            .option("alter-column-null-to-not-null.disabled", "false")
            .build());
    writer.commitChanges(SchemaChange.updateColumnType("c", DataTypes.CHAR(20)));
    writer.commitChanges(SchemaChange.updateColumnType("v", DataTypes.VARCHAR(64)));
    writer.commitChanges(SchemaChange.updateColumnType("ts", DataTypes.TIMESTAMP(6)));
    writer.commitChanges(
        SchemaChange.updateColumnType("ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)));
    writer.commitChanges(
        SchemaChange.updateColumnNullability(new String[] {"nested", "sub"}, true));
    writer.commitChanges(
        SchemaChange.updateColumnNullability(new String[] {"nested", "sub"}, false));
    writer.commitChanges(
        SchemaChange.updateColumnNullability(new String[] {"arr", "element"}, true));
    writer.commitChanges(SchemaChange.updateColumnNullability(new String[] {"mp", "value"}, true));
    writer.commitChanges(
        SchemaChange.updateColumnNullability(new String[] {"arr", "element"}, false));
    writer.commitChanges(SchemaChange.updateColumnNullability(new String[] {"mp", "value"}, false));

    FileStoreTable table =
        FileStoreTableFactory.create(
            localIo, tablePath, writer.latest().get(), CatalogEnvironment.empty());
    List<DDLInfo> ops =
        new PaimonTableDescriptor()
            .getTableOperations(new PaimonTable(TableIdentifier.of("cat", "db", "t_prec"), table));
    List<String> ddls = new java.util.ArrayList<>();
    ops.forEach(op -> ddls.add(op.getDdl()));
    assertEquals(10, ddls.size(), () -> "Expected 10 distinct DDL changes, got: " + ddls);
    assertTrue(ddls.get(0).contains("ALTER COLUMN c TYPE char(20)"), ddls::toString);
    assertTrue(ddls.get(1).contains("ALTER COLUMN v TYPE varchar(64)"), ddls::toString);
    assertTrue(ddls.get(2).contains("ALTER COLUMN ts TYPE timestamp"), ddls::toString);
    assertTrue(ddls.get(3).contains("ALTER COLUMN ltz TYPE timestamp_ltz"), ddls::toString);
    assertEquals(
        "ALTER TABLE t_prec ALTER COLUMN nested.sub DROP NOT NULL",
        ddls.get(4).trim(),
        ddls::toString);
    assertEquals(
        "ALTER TABLE t_prec ALTER COLUMN nested.sub SET NOT NULL",
        ddls.get(5).trim(),
        ddls::toString);
    assertEquals("ALTER TABLE t_prec ALTER COLUMN arr.element DROP NOT NULL", ddls.get(6).trim());
    assertEquals("ALTER TABLE t_prec ALTER COLUMN mp.value DROP NOT NULL", ddls.get(7).trim());
    assertEquals("ALTER TABLE t_prec ALTER COLUMN arr.element SET NOT NULL", ddls.get(8).trim());
    assertEquals("ALTER TABLE t_prec ALTER COLUMN mp.value SET NOT NULL", ddls.get(9).trim());
    for (String ddl : ddls.subList(4, 10)) {
      assertDoesNotThrow(() -> CatalystSqlParser$.MODULE$.parsePlan(ddl), ddl);
    }
  }

  @Test
  void addedStructColumnRetainsRequiredChildInSparkDdl(@TempDir Path dir) throws Exception {
    org.apache.paimon.fs.Path tablePath = new org.apache.paimon.fs.Path(dir.toUri());
    LocalFileIO localIo = LocalFileIO.create();
    SchemaManager writer = new SchemaManager(localIo, tablePath);
    writer.createTable(
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .option("path", tablePath.toString())
            .build());
    writer.commitChanges(
        SchemaChange.addColumn(
            "payload",
            DataTypes.ROW(
                DataTypes.FIELD(10, "req", DataTypes.INT().notNull()),
                DataTypes.FIELD(11, "opt", DataTypes.STRING()))));

    FileStoreTable table =
        FileStoreTableFactory.create(
            localIo, tablePath, writer.latest().get(), CatalogEnvironment.empty());
    PaimonTable amoroTable = new PaimonTable(TableIdentifier.of("cat", "db", "t_struct"), table);

    List<DDLInfo> operations = new PaimonTableDescriptor().getTableOperations(amoroTable);
    assertEquals(1, operations.size());
    String ddl = operations.get(0).getDdl();
    assertEquals(
        "ALTER TABLE t_struct ADD COLUMNS (payload struct<req:int not null,opt:string>)", ddl);
    assertDoesNotThrow(() -> CatalystSqlParser$.MODULE$.parsePlan(ddl), ddl);
  }

  @Test
  void extractsNonMainBranchSchemasAndSkipsConcurrentlyDeletedOldSchemaFile(@TempDir Path dir)
      throws Exception {
    org.apache.paimon.fs.Path tablePath = new org.apache.paimon.fs.Path(dir.toUri());
    LocalFileIO localIo = LocalFileIO.create();
    SchemaManager mainWriter = new SchemaManager(localIo, tablePath);
    mainWriter.createTable(
        Schema.newBuilder()
            .column("id", DataTypes.INT())
            .option("path", tablePath.toString())
            .build());
    FileStoreTable mainTable =
        FileStoreTableFactory.create(
            localIo, tablePath, mainWriter.latest().get(), CatalogEnvironment.empty());
    mainTable.createBranch("dev");
    SchemaManager devWriter = new SchemaManager(localIo, tablePath, "dev");
    devWriter.commitChanges(SchemaChange.addColumn("dev_only_col", DataTypes.STRING()));
    FileStoreTable devTable = mainTable.switchToBranch("dev");

    List<DDLInfo> devOps =
        new PaimonTableDescriptor()
            .getTableOperations(
                new PaimonTable(TableIdentifier.of("cat", "db", "t_branch"), devTable));
    assertEquals(1, devOps.size());
    assertTrue(devOps.get(0).getDdl().contains("dev_only_col string"), devOps.get(0)::getDdl);

    // Simulate concurrent deletion of schema-0 between listAllIds() and tryFromPath().
    mainWriter.commitChanges(SchemaChange.addColumn("c1", DataTypes.INT()));
    mainWriter.commitChanges(SchemaChange.addColumn("c2", DataTypes.BIGINT()));
    LocalFileIO racedIo =
        new LocalFileIO() {
          private static final long serialVersionUID = 1L;

          @Override
          public String readFileUtf8(org.apache.paimon.fs.Path path) throws IOException {
            if ("schema-0".equals(path.getName())) {
              throw new java.io.FileNotFoundException("Simulated concurrent deletion: " + path);
            }
            return super.readFileUtf8(path);
          }
        };
    FileStoreTable racedTable =
        FileStoreTableFactory.create(
            racedIo, tablePath, mainWriter.latest().get(), CatalogEnvironment.empty());
    List<DDLInfo> racedOps =
        new PaimonTableDescriptor()
            .getTableOperations(
                new PaimonTable(TableIdentifier.of("cat", "db", "t_race"), racedTable));
    assertEquals(1, racedOps.size());
    assertTrue(racedOps.get(0).getDdl().contains("c2 bigint"), racedOps.get(0)::getDdl);
  }
}
