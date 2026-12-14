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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;

/**
 * Test helpers for constructing {@link TableMaintainerRegistry} instances with custom providers.
 */
public final class TestTableMaintainerRegistries {

  private TestTableMaintainerRegistries() {}

  /** Builds a {@link TableMaintainerRegistry} from the supplied {@code providers}. */
  public static TableMaintainerRegistry of(TableMaintainerProvider... providers) {
    return of(providers == null ? Collections.emptyList() : Arrays.asList(providers));
  }

  /** Builds a {@link TableMaintainerRegistry} from the supplied {@code providers}. */
  public static TableMaintainerRegistry of(Iterable<TableMaintainerProvider> providers) {
    return new TableMaintainerRegistry(providers == null ? Collections.emptyList() : providers);
  }

  /**
   * Loads SPI {@link TableMaintainerProvider}s and appends or overrides by {@link TableFormat}
   * using {@code additional}.
   */
  public static TableMaintainerRegistry withAdditionalProviders(
      TableMaintainerProvider... additional) {
    Map<TableFormat, TableMaintainerProvider> byFormat = new LinkedHashMap<>();
    for (TableMaintainerProvider provider : ServiceLoader.load(TableMaintainerProvider.class)) {
      registerProviderFormats(byFormat, provider);
    }
    if (additional != null) {
      for (TableMaintainerProvider provider : additional) {
        registerProviderFormats(byFormat, provider);
      }
    }

    Map<TableMaintainerProvider, Set<TableFormat>> formatsByProvider = new IdentityHashMap<>();
    for (Map.Entry<TableFormat, TableMaintainerProvider> entry : byFormat.entrySet()) {
      formatsByProvider
          .computeIfAbsent(entry.getValue(), ignored -> new LinkedHashSet<>())
          .add(entry.getKey());
    }

    List<TableMaintainerProvider> resolved = new ArrayList<>(formatsByProvider.size());
    for (Map.Entry<TableMaintainerProvider, Set<TableFormat>> entry :
        formatsByProvider.entrySet()) {
      TableMaintainerProvider provider = entry.getKey();
      Set<TableFormat> activeFormats = Collections.unmodifiableSet(entry.getValue());
      if (activeFormats.equals(provider.supportedFormats())) {
        resolved.add(provider);
      } else {
        resolved.add(new ScopedTableMaintainerProvider(provider, activeFormats));
      }
    }
    return new TableMaintainerRegistry(resolved);
  }

  private static void registerProviderFormats(
      Map<TableFormat, TableMaintainerProvider> byFormat, TableMaintainerProvider provider) {
    if (provider == null || provider.supportedFormats() == null) {
      return;
    }
    for (TableFormat format : provider.supportedFormats()) {
      if (format != null) {
        byFormat.put(format, provider);
      }
    }
  }

  private static final class ScopedTableMaintainerProvider implements TableMaintainerProvider {
    private final TableMaintainerProvider delegate;
    private final Set<TableFormat> formats;

    private ScopedTableMaintainerProvider(
        TableMaintainerProvider delegate, Set<TableFormat> formats) {
      this.delegate = delegate;
      this.formats = formats;
    }

    @Override
    public Set<TableFormat> supportedFormats() {
      return formats;
    }

    @Override
    public TableMaintainer create(AmoroTable<?> table, TableMaintainerContext context) {
      return delegate.create(table, context);
    }
  }
}
