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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
import org.apache.amoro.maintainer.TableMaintainer;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.maintainer.TableMaintainerProvider;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;

/**
 * Aggregated SPI registry of {@link TableMaintainerProvider} implementations so AMS delegates table
 * maintenance creation by {@link TableFormat} without importing format-specific maintainer types.
 */
public final class TableMaintainerRegistry {

  private static final TableMaintainerRegistry INSTANCE =
      new TableMaintainerRegistry(ServiceLoader.load(TableMaintainerProvider.class));

  private final Map<TableFormat, TableMaintainerProvider> providersByFormat;

  @VisibleForTesting
  TableMaintainerRegistry(Iterable<TableMaintainerProvider> providers) {
    Map<TableFormat, TableMaintainerProvider> registered = new LinkedHashMap<>();
    for (TableMaintainerProvider provider : providers) {
      if (provider == null) {
        continue;
      }
      Set<TableFormat> formats = provider.supportedFormats();
      if (formats == null) {
        continue;
      }
      for (TableFormat format : formats) {
        if (format == null) {
          continue;
        }
        TableMaintainerProvider existing = registered.putIfAbsent(format, provider);
        if (existing != null && existing != provider) {
          throw new IllegalStateException(
              "Duplicate TableMaintainerProvider registration for format "
                  + format
                  + ": existing="
                  + existing.getClass().getName()
                  + ", new="
                  + provider.getClass().getName());
        }
      }
    }
    this.providersByFormat = Collections.unmodifiableMap(registered);
  }

  public static TableMaintainerRegistry instance() {
    return INSTANCE;
  }

  /** Creates a {@link TableMaintainer} for {@code table} using its format's SPI provider. */
  public TableMaintainer create(AmoroTable<?> table, TableMaintainerContext context) {
    Objects.requireNonNull(table, "table must not be null");
    Objects.requireNonNull(context, "context must not be null");
    TableFormat format = table.format();
    TableMaintainerProvider provider = providersByFormat.get(format);
    if (provider == null) {
      throw new IllegalArgumentException(
          "Unsupported table format "
              + format
              + " (original type: "
              + (table.originalTable() == null
                  ? "null"
                  : table.originalTable().getClass().getName())
              + ")");
    }
    return provider.create(table, context);
  }
}
