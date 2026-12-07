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

package org.apache.amoro.formats.iceberg.maintainer;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
import org.apache.amoro.maintainer.TableMaintainer;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.maintainer.TableMaintainerProvider;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableSet;
import org.apache.amoro.table.MixedTable;
import org.apache.iceberg.Table;

import java.util.Objects;
import java.util.Set;

/**
 * {@link TableMaintainerProvider} SPI implementation for Iceberg, Mixed-Iceberg, and Mixed-Hive.
 */
public final class IcebergTableMaintainerProvider implements TableMaintainerProvider {

  private static final Set<TableFormat> SUPPORTED_FORMATS =
      ImmutableSet.of(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE);

  @Override
  public Set<TableFormat> supportedFormats() {
    return SUPPORTED_FORMATS;
  }

  @Override
  public TableMaintainer create(AmoroTable<?> table, TableMaintainerContext context) {
    Objects.requireNonNull(table, "table must not be null");
    Objects.requireNonNull(context, "context must not be null");
    TableFormat format = table.format();
    if (format == TableFormat.MIXED_HIVE || format == TableFormat.MIXED_ICEBERG) {
      MixedTable mixedTable = (MixedTable) table.originalTable();
      return new MixedTableMaintainer(mixedTable, context);
    }
    if (format == TableFormat.ICEBERG) {
      return new IcebergTableMaintainer((Table) table.originalTable(), table.id(), context);
    }
    throw new IllegalArgumentException(
        "Unsupported table format "
            + format
            + " (original type: "
            + (table.originalTable() == null ? "null" : table.originalTable().getClass().getName())
            + ")");
  }
}
