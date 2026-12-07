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

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableFormat;
import org.apache.amoro.maintainer.TableMaintainer;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.maintainer.TableMaintainerProvider;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.Set;

/** Unit tests for SPI-backed {@link TableMaintainerRegistry}. */
class TestTableMaintainerRegistry {

  @Test
  void routesByTableFormatAndRejectsUnsupportedOrDuplicateProviders() {
    TableFormat customFormat = TableFormat.register("TEST_MAINTAINER_REGISTRY_CUSTOM");
    TableMaintainer maintainer = mock(TableMaintainer.class);
    TableMaintainerProvider provider =
        new TableMaintainerProvider() {
          @Override
          public Set<TableFormat> supportedFormats() {
            return Collections.singleton(customFormat);
          }

          @Override
          public TableMaintainer create(AmoroTable<?> table, TableMaintainerContext context) {
            return maintainer;
          }
        };

    TableMaintainerRegistry registry =
        new TableMaintainerRegistry(Collections.singletonList(provider));
    AmoroTable<?> customTable = mock(AmoroTable.class);
    when(customTable.format()).thenReturn(customFormat);
    TableMaintainerContext context = mock(TableMaintainerContext.class);

    assertSame(maintainer, registry.create(customTable, context));

    AmoroTable<?> unknownTable = mock(AmoroTable.class);
    TableFormat unknownFormat = TableFormat.register("TEST_MAINTAINER_REGISTRY_UNSUPPORTED");
    when(unknownTable.format()).thenReturn(unknownFormat);
    assertThrows(IllegalArgumentException.class, () -> registry.create(unknownTable, context));

    TableMaintainerProvider conflicting =
        new TableMaintainerProvider() {
          @Override
          public Set<TableFormat> supportedFormats() {
            return Collections.singleton(customFormat);
          }

          @Override
          public TableMaintainer create(AmoroTable<?> table, TableMaintainerContext context) {
            return maintainer;
          }
        };
    assertThrows(
        IllegalStateException.class,
        () -> new TableMaintainerRegistry(Arrays.asList(provider, conflicting)));
  }

  @Test
  void spiRegistryRejectsPaimonTableWithoutLegacyAmsFallback() {
    AmoroTable<?> paimonTable = mock(AmoroTable.class);
    when(paimonTable.format()).thenReturn(TableFormat.PAIMON);
    TableMaintainerContext context = mock(TableMaintainerContext.class);

    assertThrows(
        IllegalArgumentException.class,
        () -> TableMaintainerRegistry.instance().create(paimonTable, context));
    verify(paimonTable).format();
  }
}
