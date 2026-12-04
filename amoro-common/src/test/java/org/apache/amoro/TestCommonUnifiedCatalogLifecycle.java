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

package org.apache.amoro;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.api.CatalogMeta;
import org.apache.amoro.catalog.CatalogTestHelpers;
import org.apache.amoro.properties.CatalogMetaProperties;
import org.apache.amoro.table.TableMetaStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLConnection;
import java.net.URLStreamHandler;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

class TestCommonUnifiedCatalogLifecycle {

  private static final List<TrackingFormatCatalog> CREATED_PAIMON =
      Collections.synchronizedList(new ArrayList<>());
  private static final AtomicBoolean FAIL_ICEBERG_CREATE = new AtomicBoolean(false);

  @AfterEach
  void reset() {
    CREATED_PAIMON.clear();
    FAIL_ICEBERG_CREATE.set(false);
  }

  @Test
  void refreshDoesNotMutateSuppliedMetaAndClosesReplacedOrFailedAndClosedFormatCatalogs()
      throws Exception {
    withServiceLoader(
        () -> {
          Map<String, String> serverProps = new HashMap<>();
          serverProps.put("warehouse", "/tmp/w1");
          CatalogMeta initial =
              CatalogTestHelpers.buildCatalogMeta(
                  "cat_lifecycle",
                  CatalogMetaProperties.CATALOG_TYPE_HADOOP,
                  serverProps,
                  TableFormat.PAIMON,
                  TableFormat.ICEBERG);
          AtomicReference<CatalogMeta> upstream = new AtomicReference<>(initial);
          Map<String, String> clientProps = Collections.singletonMap("client.override", "v1");

          CommonUnifiedCatalog catalog = new CommonUnifiedCatalog(upstream::get, clientProps);
          assertFalse(
              initial.getCatalogProperties().containsKey("client.override"),
              "Constructor must not mutate caller/supplier CatalogMeta in-place");
          assertEquals(1, CREATED_PAIMON.size());
          TrackingFormatCatalog first = CREATED_PAIMON.get(0);
          assertFalse(first.closed.get());

          // Unchanged upstream meta (without clientProps merged into it!) must be a no-op refresh:
          // previously refresh() merged clientProperties onto this.meta instead of newMeta, causing
          // newMeta.equals(this.meta) to be FALSE on unchanged meta AND dropping clientProperties!
          CatalogMeta unchanged = initial.deepCopy();
          upstream.set(unchanged);
          catalog.refresh();
          assertEquals(1, CREATED_PAIMON.size(), "Unchanged meta must not rebuild FormatCatalogs");
          assertFalse(first.closed.get());
          assertEquals("v1", catalog.properties().get("client.override"));

          // Changed upstream meta rebuilds FormatCatalogs and actively closes replaced instances.
          CatalogMeta updated = initial.deepCopy();
          updated.getCatalogProperties().put("warehouse", "/tmp/w2");
          upstream.set(updated);
          catalog.refresh();
          assertEquals(2, CREATED_PAIMON.size());
          TrackingFormatCatalog second = CREATED_PAIMON.get(1);
          assertTrue(first.closed.get(), "Replaced FormatCatalog must be closed on refresh()");
          assertFalse(second.closed.get());
          assertEquals("v1", catalog.properties().get("client.override"));

          // Partial initialization failure during refresh closes newly created FormatCatalogs and
          // keeps the active second catalog alive.
          FAIL_ICEBERG_CREATE.set(true);
          CatalogMeta broken = updated.deepCopy();
          broken.getCatalogProperties().put("warehouse", "/tmp/w3");
          upstream.set(broken);
          assertThrows(IllegalStateException.class, catalog::refresh);
          assertEquals(3, CREATED_PAIMON.size());
          assertTrue(
              CREATED_PAIMON.get(2).closed.get(),
              "Partially created FormatCatalog must be closed when refresh initialization fails");
          assertFalse(second.closed.get(), "Previous active catalog must survive failed refresh");

          // Explicit close() closes remaining active FormatCatalogs.
          catalog.close();
          assertTrue(second.closed.get(), "Active FormatCatalog must be closed on catalog.close()");
        });
  }

  private static void withServiceLoader(Runnable runnable) throws Exception {
    ClassLoader previous = Thread.currentThread().getContextClassLoader();
    String serviceResource = "META-INF/services/" + FormatCatalogFactory.class.getName();
    byte[] payload =
        (PaimonTrackingFactory.class.getName()
                + "\n"
                + FailingIcebergFactory.class.getName()
                + "\n")
            .getBytes(StandardCharsets.UTF_8);
    URL fakeUrl =
        new URL(
            "memory",
            "",
            -1,
            "/services",
            new URLStreamHandler() {
              @Override
              protected URLConnection openConnection(URL u) {
                return new URLConnection(u) {
                  @Override
                  public void connect() {}

                  @Override
                  public InputStream getInputStream() {
                    return new ByteArrayInputStream(payload);
                  }
                };
              }
            });
    ClassLoader custom =
        new ClassLoader(previous) {
          @Override
          public Enumeration<URL> getResources(String name) throws IOException {
            if (serviceResource.equals(name)) {
              return Collections.enumeration(Collections.singletonList(fakeUrl));
            }
            return super.getResources(name);
          }
        };
    Thread.currentThread().setContextClassLoader(custom);
    try {
      runnable.run();
    } finally {
      Thread.currentThread().setContextClassLoader(previous);
    }
  }

  public static class PaimonTrackingFactory implements FormatCatalogFactory {
    @Override
    public FormatCatalog create(
        String name,
        String metastoreType,
        Map<String, String> properties,
        TableMetaStore metaStore) {
      TrackingFormatCatalog created = new TrackingFormatCatalog();
      CREATED_PAIMON.add(created);
      return created;
    }

    @Override
    public TableFormat format() {
      return TableFormat.PAIMON;
    }

    @Override
    public Map<String, String> convertCatalogProperties(
        String catalogName, String metastoreType, Map<String, String> unifiedCatalogProperties) {
      return unifiedCatalogProperties;
    }
  }

  public static class FailingIcebergFactory implements FormatCatalogFactory {
    @Override
    public FormatCatalog create(
        String name,
        String metastoreType,
        Map<String, String> properties,
        TableMetaStore metaStore) {
      if (FAIL_ICEBERG_CREATE.get()) {
        throw new IllegalStateException("Injected Iceberg factory failure");
      }
      return new TrackingFormatCatalog();
    }

    @Override
    public TableFormat format() {
      return TableFormat.ICEBERG;
    }

    @Override
    public Map<String, String> convertCatalogProperties(
        String catalogName, String metastoreType, Map<String, String> unifiedCatalogProperties) {
      return unifiedCatalogProperties;
    }
  }

  private static class TrackingFormatCatalog implements FormatCatalog {
    private final AtomicBoolean closed = new AtomicBoolean(false);

    @Override
    public List<String> listDatabases() {
      return Collections.emptyList();
    }

    @Override
    public void createDatabase(String databaseName) {}

    @Override
    public void dropDatabase(String databaseName) {}

    @Override
    public boolean databaseExists(String database) {
      return false;
    }

    @Override
    public boolean tableExists(String database, String table) {
      return false;
    }

    @Override
    public List<String> listTables(String database) {
      return Collections.emptyList();
    }

    @Override
    public AmoroTable<?> loadTable(String database, String table) {
      throw new NoSuchTableException("none");
    }

    @Override
    public boolean dropTable(String database, String table, boolean purge) {
      return false;
    }

    @Override
    public void close() {
      closed.set(true);
    }
  }
}
