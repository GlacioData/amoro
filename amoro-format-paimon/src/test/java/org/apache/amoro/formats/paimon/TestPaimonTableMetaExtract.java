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
}
