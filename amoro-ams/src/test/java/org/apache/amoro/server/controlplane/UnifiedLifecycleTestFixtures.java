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

package org.apache.amoro.server.controlplane;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.FormatCatalog;
import org.apache.amoro.FormatCatalogFactory;
import org.apache.amoro.TableFormat;
import org.apache.amoro.formats.lance.LanceTable;
import org.apache.amoro.maintainer.TableMaintainer;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.maintainer.TableMaintainerProvider;
import org.apache.amoro.server.optimizing.maintainer.TableMaintainerRegistry;
import org.apache.amoro.server.optimizing.maintainer.TestTableMaintainerRegistries;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.server.table.DefaultTableRuntimeFactory;
import org.apache.amoro.server.table.TestTableRuntimeFixtures;
import org.apache.amoro.table.FormatPendingInput;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.table.TableRuntimeSupport;
import org.apache.amoro.table.health.TableHealthSupport;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shared multi-lake test fixtures (Iceberg, Paimon, Lance) for unified lifecycle integration tests.
 */
public final class UnifiedLifecycleTestFixtures {

  private static final String TEST_LIFECYCLE_PLUGINS_RESOURCE =
      "/lifecycle/test-lifecycle-plugins.yaml";
  private static final int DEFAULT_ROWS_PER_FRAGMENT = 4;

  private UnifiedLifecycleTestFixtures() {}

  /**
   * Copies {@value #TEST_LIFECYCLE_PLUGINS_RESOURCE} into {@code
   * targetPluginsDir.resolve("lifecycle-plugins.yaml")}.
   */
  public static Path copyTestLifecyclePluginsYaml(Path targetPluginsDir) throws IOException {
    Objects.requireNonNull(targetPluginsDir, "targetPluginsDir must not be null");
    Files.createDirectories(targetPluginsDir);
    Path destination = targetPluginsDir.resolve("lifecycle-plugins.yaml");
    try (InputStream in =
        UnifiedLifecycleTestFixtures.class.getResourceAsStream(TEST_LIFECYCLE_PLUGINS_RESOURCE)) {
      if (in == null) {
        throw new IOException(
            "Classpath test resource not found: " + TEST_LIFECYCLE_PLUGINS_RESOURCE);
      }
      Files.copy(in, destination, StandardCopyOption.REPLACE_EXISTING);
    }
    return destination;
  }

  /**
   * Returns a test-level {@link FormatCatalogFactory} for {@link LanceTable#LANCE_FORMAT} with a
   * minimal {@link TableRuntimeSupport} backed by {@link
   * DefaultTableRuntime#DEFAULT_PENDING_INPUT_KEY}.
   */
  public static FormatCatalogFactory lanceTestCatalogFactory() {
    TableRuntimeSupport runtimeSupport =
        new TableRuntimeSupport() {
          @Override
          public StateKey<? extends FormatPendingInput> pendingInputKey() {
            return DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY;
          }
        };
    return new FormatCatalogFactory() {
      @Override
      public FormatCatalog create(
          String catalogName,
          String metastoreType,
          Map<String, String> properties,
          TableMetaStore metaStore) {
        throw new UnsupportedOperationException(
            "Lance test catalog factory does not create catalogs");
      }

      @Override
      public TableHealthSupport healthSupport() {
        return TableHealthSupport.NONE;
      }

      @Override
      public Optional<TableRuntimeSupport> runtimeSupport() {
        return Optional.of(runtimeSupport);
      }

      @Override
      public TableFormat format() {
        return LanceTable.LANCE_FORMAT;
      }

      @Override
      public Map<String, String> convertCatalogProperties(
          String catalogName, String metastoreType, Map<String, String> unifiedCatalogProperties) {
        return unifiedCatalogProperties == null
            ? Collections.emptyMap()
            : new HashMap<>(unifiedCatalogProperties);
      }
    };
  }

  /**
   * Creates a {@link DefaultTableRuntimeFactory} that recognizes SPI formats as well as {@link
   * LanceTable#LANCE_FORMAT}.
   */
  public static DefaultTableRuntimeFactory runtimeFactoryWithLance() {
    return TestTableRuntimeFixtures.runtimeFactoryWithAdditional(lanceTestCatalogFactory());
  }

  /** Creates a new {@link StubLanceMaintainerProvider} with zero recorded invocations. */
  public static StubLanceMaintainerProvider stubLanceMaintainerProvider() {
    return new StubLanceMaintainerProvider();
  }

  /**
   * Builds a {@link TableMaintainerRegistry} combining SPI providers with {@code lanceProvider}.
   */
  public static TableMaintainerRegistry maintainerRegistryWithLance(
      TableMaintainerProvider lanceProvider) {
    Objects.requireNonNull(lanceProvider, "lanceProvider must not be null");
    return TestTableMaintainerRegistries.withAdditionalProviders(lanceProvider);
  }

  /**
   * Creates an on-disk {@link LanceTable} under {@code dir} initialized with {@code fragmentCount}
   * fragments ready for lifecycle testing.
   */
  public static LanceTable createLanceTable(Path dir, String tableName, int fragmentCount)
      throws IOException {
    Objects.requireNonNull(dir, "dir must not be null");
    Objects.requireNonNull(tableName, "tableName must not be null");
    if (fragmentCount < 0) {
      throw new IllegalArgumentException(
          "fragmentCount must not be negative, got " + fragmentCount);
    }
    TableIdentifier id = TableIdentifier.of("catalog", "db", tableName);
    if (fragmentCount == 0) {
      return new LanceTable(id, dir);
    }
    int[] rowsPerFragment = new int[fragmentCount];
    Arrays.fill(rowsPerFragment, DEFAULT_ROWS_PER_FRAGMENT);
    return new LanceTable(id, dir, rowsPerFragment);
  }

  /** Functional callback executed against a {@link LanceTable} during maintenance stubbing. */
  @FunctionalInterface
  public interface LanceMaintenanceAction {
    Map<String, String> execute(LanceTable table) throws IOException;
  }

  /** Void callback executed against a {@link LanceTable} during tag maintenance stubbing. */
  @FunctionalInterface
  public interface LanceVoidAction {
    void execute(LanceTable table) throws IOException;
  }

  /**
   * Test {@link TableMaintainerProvider} for {@link LanceTable#LANCE_FORMAT} that records call
   * counts and optionally delegates maintenance operations to {@link LanceTable}.
   */
  public static final class StubLanceMaintainerProvider implements TableMaintainerProvider {

    private final AtomicInteger expireSnapshotsCalls = new AtomicInteger();
    private final AtomicInteger cleanOrphanFilesCalls = new AtomicInteger();
    private final AtomicInteger cleanDanglingDeleteFilesCalls = new AtomicInteger();
    private final AtomicInteger expireDataCalls = new AtomicInteger();
    private final AtomicInteger autoCreateTagsCalls = new AtomicInteger();
    private final List<StubLanceMaintainer> createdMaintainers = new CopyOnWriteArrayList<>();

    private volatile LanceMaintenanceAction expireSnapshotsAction;
    private volatile LanceMaintenanceAction cleanOrphanFilesAction;
    private volatile LanceMaintenanceAction cleanDanglingDeleteFilesAction;
    private volatile LanceMaintenanceAction expireDataAction;
    private volatile LanceVoidAction autoCreateTagsAction;

    /** Configures an optional callback for {@link TableMaintainer#expireSnapshots()}. */
    public StubLanceMaintainerProvider onExpireSnapshots(LanceMaintenanceAction action) {
      this.expireSnapshotsAction = action;
      return this;
    }

    /** Configures an optional callback for {@link TableMaintainer#cleanOrphanFiles()}. */
    public StubLanceMaintainerProvider onCleanOrphanFiles(LanceMaintenanceAction action) {
      this.cleanOrphanFilesAction = action;
      return this;
    }

    /** Configures an optional callback for {@link TableMaintainer#cleanDanglingDeleteFiles()}. */
    public StubLanceMaintainerProvider onCleanDanglingDeleteFiles(LanceMaintenanceAction action) {
      this.cleanDanglingDeleteFilesAction = action;
      return this;
    }

    /** Configures an optional callback for {@link TableMaintainer#expireData()}. */
    public StubLanceMaintainerProvider onExpireData(LanceMaintenanceAction action) {
      this.expireDataAction = action;
      return this;
    }

    /** Configures an optional callback for {@link TableMaintainer#autoCreateTags()}. */
    public StubLanceMaintainerProvider onAutoCreateTags(LanceVoidAction action) {
      this.autoCreateTagsAction = action;
      return this;
    }

    /**
     * Wires {@link TableMaintainer#expireSnapshots()} and {@link
     * TableMaintainer#cleanOrphanFiles()} to execute {@link LanceTable#expireBefore(long)} and
     * {@link LanceTable#reclaimUnreferencedFragments()} against the target {@link LanceTable}.
     */
    public StubLanceMaintainerProvider executeOnLanceTable() {
      this.expireSnapshotsAction =
          table -> {
            int expired = table.expireBefore(Long.MAX_VALUE);
            return Collections.singletonMap("expiredManifests", Integer.toString(expired));
          };
      this.cleanOrphanFilesAction =
          table -> {
            int deleted = table.reclaimUnreferencedFragments();
            return Collections.singletonMap("deletedFragments", Integer.toString(deleted));
          };
      return this;
    }

    @Override
    public Set<TableFormat> supportedFormats() {
      return Collections.singleton(LanceTable.LANCE_FORMAT);
    }

    @Override
    public TableMaintainer create(AmoroTable<?> table, TableMaintainerContext context) {
      Objects.requireNonNull(table, "table must not be null");
      Objects.requireNonNull(context, "context must not be null");
      StubLanceMaintainer maintainer = new StubLanceMaintainer(this, table, context);
      createdMaintainers.add(maintainer);
      return maintainer;
    }

    public int expireSnapshotsCalls() {
      return expireSnapshotsCalls.get();
    }

    public int cleanOrphanFilesCalls() {
      return cleanOrphanFilesCalls.get();
    }

    public int cleanDanglingDeleteFilesCalls() {
      return cleanDanglingDeleteFilesCalls.get();
    }

    public int expireDataCalls() {
      return expireDataCalls.get();
    }

    public int autoCreateTagsCalls() {
      return autoCreateTagsCalls.get();
    }

    public List<StubLanceMaintainer> createdMaintainers() {
      return Collections.unmodifiableList(createdMaintainers);
    }

    public StubLanceMaintainer lastCreated() {
      if (createdMaintainers.isEmpty()) {
        return null;
      }
      return createdMaintainers.get(createdMaintainers.size() - 1);
    }
  }

  /**
   * Test {@link TableMaintainer} for {@link LanceTable} exposing per-instance call counters and
   * optional {@link LanceTable} actions.
   */
  public static final class StubLanceMaintainer implements TableMaintainer {

    private final StubLanceMaintainerProvider provider;
    private final AmoroTable<?> table;
    private final TableMaintainerContext context;

    private final AtomicInteger expireSnapshotsCalls = new AtomicInteger();
    private final AtomicInteger cleanOrphanFilesCalls = new AtomicInteger();
    private final AtomicInteger cleanDanglingDeleteFilesCalls = new AtomicInteger();
    private final AtomicInteger expireDataCalls = new AtomicInteger();
    private final AtomicInteger autoCreateTagsCalls = new AtomicInteger();

    private StubLanceMaintainer(
        StubLanceMaintainerProvider provider, AmoroTable<?> table, TableMaintainerContext context) {
      this.provider = provider;
      this.table = table;
      this.context = context;
    }

    @Override
    public Map<String, String> cleanOrphanFiles() {
      cleanOrphanFilesCalls.incrementAndGet();
      provider.cleanOrphanFilesCalls.incrementAndGet();
      return runAction(provider.cleanOrphanFilesAction);
    }

    @Override
    public Map<String, String> cleanDanglingDeleteFiles() {
      cleanDanglingDeleteFilesCalls.incrementAndGet();
      provider.cleanDanglingDeleteFilesCalls.incrementAndGet();
      return runAction(provider.cleanDanglingDeleteFilesAction);
    }

    @Override
    public Map<String, String> expireSnapshots() {
      expireSnapshotsCalls.incrementAndGet();
      provider.expireSnapshotsCalls.incrementAndGet();
      return runAction(provider.expireSnapshotsAction);
    }

    @Override
    public Map<String, String> expireData() {
      expireDataCalls.incrementAndGet();
      provider.expireDataCalls.incrementAndGet();
      return runAction(provider.expireDataAction);
    }

    @Override
    public void autoCreateTags() {
      autoCreateTagsCalls.incrementAndGet();
      provider.autoCreateTagsCalls.incrementAndGet();
      LanceVoidAction action = provider.autoCreateTagsAction;
      LanceTable lanceTable = unwrapLanceTable();
      if (action != null && lanceTable != null) {
        try {
          action.execute(lanceTable);
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }
    }

    public int expireSnapshotsCalls() {
      return expireSnapshotsCalls.get();
    }

    public int cleanOrphanFilesCalls() {
      return cleanOrphanFilesCalls.get();
    }

    public int cleanDanglingDeleteFilesCalls() {
      return cleanDanglingDeleteFilesCalls.get();
    }

    public int expireDataCalls() {
      return expireDataCalls.get();
    }

    public int autoCreateTagsCalls() {
      return autoCreateTagsCalls.get();
    }

    public AmoroTable<?> table() {
      return table;
    }

    public TableMaintainerContext context() {
      return context;
    }

    private Map<String, String> runAction(LanceMaintenanceAction action) {
      LanceTable lanceTable = unwrapLanceTable();
      if (action == null || lanceTable == null) {
        return Collections.emptyMap();
      }
      try {
        Map<String, String> result = action.execute(lanceTable);
        return result == null ? Collections.emptyMap() : result;
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }

    private LanceTable unwrapLanceTable() {
      if (table instanceof LanceTable) {
        return (LanceTable) table;
      }
      Object original = table.originalTable();
      return original instanceof LanceTable ? (LanceTable) original : null;
    }
  }
}
