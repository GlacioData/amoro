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

import org.apache.amoro.AlreadyExistsException;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.DatabaseNotEmptyException;
import org.apache.amoro.FormatCatalog;
import org.apache.amoro.NoSuchDatabaseException;
import org.apache.amoro.NoSuchTableException;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableMetaStore;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;

public class PaimonCatalog implements FormatCatalog {

  private final Catalog catalog;

  private final String name;

  private final Map<String, String> catalogProperties;

  private final TableMetaStore tableMetaStore;

  private final Map<String, String> tableDefaults;

  public PaimonCatalog(Catalog catalog, String name) {
    this(catalog, name, ImmutableMap.of());
  }

  public PaimonCatalog(Catalog catalog, String name, Map<String, String> catalogProperties) {
    this(catalog, name, catalogProperties, null);
  }

  public PaimonCatalog(
      Catalog catalog,
      String name,
      Map<String, String> catalogProperties,
      TableMetaStore tableMetaStore) {
    this.catalog = catalog;
    this.name = name;
    this.catalogProperties =
        catalogProperties == null ? ImmutableMap.of() : ImmutableMap.copyOf(catalogProperties);
    this.tableDefaults = parseTableDefaults(this.catalogProperties);
    this.tableMetaStore = tableMetaStore;
  }

  private static Map<String, String> parseTableDefaults(Map<String, String> properties) {
    Map<String, String> defaults = new HashMap<>();
    properties.forEach(
        (key, value) -> {
          if (key.startsWith(Catalog.TABLE_DEFAULT_OPTION_PREFIX)) {
            String tableOption = key.substring(Catalog.TABLE_DEFAULT_OPTION_PREFIX.length());
            if (tableOption.isEmpty()) {
              throw new IllegalArgumentException(
                  Catalog.TABLE_DEFAULT_OPTION_PREFIX + " must be followed by a table option name");
            }
            defaults.put(tableOption, value);
          }
        });
    return ImmutableMap.copyOf(defaults);
  }

  private Table withRuntimeTableDefaults(Table table) {
    if (tableDefaults.isEmpty() || !(table instanceof FileStoreTable)) {
      return table;
    }
    FileStoreTable fileStoreTable = (FileStoreTable) table;
    Map<String, String> tableOptions = fileStoreTable.options();
    if (tableOptions.keySet().containsAll(tableDefaults.keySet())) {
      return table;
    }
    Map<String, String> missingDefaults = new HashMap<>(tableDefaults);
    missingDefaults.keySet().removeAll(tableOptions.keySet());
    // Use native option validation without rebinding the captured schema through time travel.
    return fileStoreTable.copyWithoutTimeTravel(missingDefaults);
  }

  @Override
  public List<String> listDatabases() {
    return doAs(catalog::listDatabases);
  }

  @Override
  public boolean databaseExists(String database) {
    return doAs(
        () -> {
          try {
            catalog.getDatabase(database);
            return true;
          } catch (Catalog.DatabaseNotExistException e) {
            return false;
          }
        });
  }

  @Override
  public boolean tableExists(String database, String table) {
    return doAs(
        () -> {
          try {
            catalog.getTable(Identifier.create(database, table));
            return true;
          } catch (Catalog.TableNotExistException e) {
            return false;
          }
        });
  }

  @Override
  public void createDatabase(String database) {
    doAs(
        () -> {
          try {
            catalog.createDatabase(database, false);
            return null;
          } catch (Catalog.DatabaseAlreadyExistException e) {
            throw new AlreadyExistsException(e);
          }
        });
  }

  @Override
  public void dropDatabase(String database) {
    doAs(
        () -> {
          try {
            catalog.dropDatabase(database, false, false);
            return null;
          } catch (Catalog.DatabaseNotExistException e) {
            throw new NoSuchDatabaseException(e);
          } catch (Catalog.DatabaseNotEmptyException e) {
            throw new DatabaseNotEmptyException(e);
          }
        });
  }

  @Override
  public AmoroTable<?> loadTable(String database, String table) {
    Identifier identifier = Identifier.create(database, table);
    return doAs(() -> wrapTable(identifier, getNativeTable(identifier)));
  }

  private Table getNativeTable(Identifier identifier) {
    try {
      return catalog.getTable(identifier);
    } catch (Catalog.TableNotExistException e) {
      throw new NoSuchTableException(e);
    }
  }

  private PaimonTable wrapTable(Identifier identifier, Table nativeTable) {
    PaimonTable result =
        new PaimonTable(
            TableIdentifier.of(name, identifier.getDatabaseName(), identifier.getObjectName()),
            withRuntimeTableDefaults(nativeTable),
            catalogProperties,
            tableMetaStore);
    result.withCatalogRefresh(() -> doAs(() -> refreshTable(identifier, nativeTable)));
    result.withTagContext(
        () ->
            doAs(
                () -> {
                  // A schema lookup on the cached path cannot detect a catalog remap while the
                  // previous table still exists. Resolve the identifier again before Tag access.
                  // Paimon 1.4.2 CachingCatalog#getTable and #invalidateTable:
                  // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/catalog/CachingCatalog.java#L228-L255
                  // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/catalog/CachingCatalog.java#L321-L334
                  return withRuntimeTableDefaults(reloadNativeTable(identifier));
                }),
        catalog.supportsVersionManagement());
    return result;
  }

  private Table reloadNativeTable(Identifier identifier) {
    catalog.invalidateTable(identifier);
    return getNativeTable(identifier);
  }

  private Optional<PaimonTable> refreshTable(Identifier identifier, Table cached) {
    if (!(cached instanceof FileStoreTable)) {
      return Optional.empty();
    }
    FileStoreTable storeTable = (FileStoreTable) cached;
    SchemaManager schemaManager = storeTable.schemaManager();
    if (schemaManager == null) {
      return Optional.empty();
    }
    // SchemaManager#latest lists schema files and reads the latest one. Check at runtime refresh
    // and commit boundaries so regular catalog loads can reuse the cached native table.
    // Paimon 1.4.2 SchemaManager#latest and #commitChanges:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L135-L144
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L252-L280
    Optional<TableSchema> latest = schemaManager.latest();
    if (latest.isPresent() && !hasPersistedSchemaChanged(storeTable.schema(), latest.get())) {
      return Optional.empty();
    }
    return Optional.of(wrapTable(identifier, reloadNativeTable(identifier)));
  }

  private static boolean hasPersistedSchemaChanged(TableSchema cached, TableSchema latest) {
    if (cached == null) {
      return true;
    }
    // Persisted option changes advance the schema ID. Native runtime copies can also add
    // in-memory options for the same schema (Paimon 1.4.2 AbstractFileStoreTable.java#L361-L368).
    return cached.id() != latest.id()
        || cached.timeMillis() != latest.timeMillis()
        || cached.highestFieldId() != latest.highestFieldId()
        || !Objects.equals(cached.fields(), latest.fields())
        || !Objects.equals(cached.partitionKeys(), latest.partitionKeys())
        || !Objects.equals(cached.primaryKeys(), latest.primaryKeys())
        || !Objects.equals(cached.comment(), latest.comment());
  }

  @Override
  public void close() {
    doAs(
        () -> {
          catalog.close();
          return null;
        });
  }

  @Override
  public List<String> listTables(String database) {
    return doAs(
        () -> {
          try {
            return catalog.listTables(database);
          } catch (Catalog.DatabaseNotExistException e) {
            throw new NoSuchDatabaseException(e);
          }
        });
  }

  @Override
  public boolean dropTable(String database, String table, boolean purge) {
    return doAs(
        () -> {
          try {
            catalog.dropTable(Identifier.create(database, table), purge);
            return true;
          } catch (Catalog.TableNotExistException e) {
            return false;
          }
        });
  }

  private <T> T doAs(Callable<T> callable) {
    if (tableMetaStore == null) {
      return call(callable);
    }
    return tableMetaStore.doAs(callable);
  }

  private <T> T call(Callable<T> callable) {
    try {
      return callable.call();
    } catch (RuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new RuntimeException("Run with Paimon catalog authentication context failed.", e);
    }
  }
}
