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

package org.apache.amoro.server.table;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.PaimonTableCreationTime;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.table.StateKey;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class TestDefaultTableRuntimeFactory {

  @Test
  public void testLegacyFormatsKeepTheirOriginalStateSet() {
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    for (TableFormat format :
        new TableFormat[] {
          TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG, TableFormat.MIXED_HIVE
        }) {
      ServerTableIdentifier id = ServerTableIdentifier.of("catalog", "database", "table", format);
      java.util.List<org.apache.amoro.table.StateKey<?>> states =
          factory.accept(id, Collections.emptyMap()).get().requiredStateKeys();
      Assert.assertFalse(
          states.stream().anyMatch(key -> key.getKey().equals("paimon_health_comparison_v1")));
      Assert.assertFalse(
          states.stream().anyMatch(key -> key.getKey().equals("paimon_table_creation_time")));
      Assert.assertTrue(states.stream().anyMatch(key -> key.getKey().equals("pending_input")));
    }
  }

  @Test
  public void testAcceptPaimonWithoutProcessFactory() {
    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("catalog", "database", "table", TableFormat.PAIMON);

    Assert.assertTrue(factory.accept(identifier, Collections.emptyMap()).isPresent());
    Assert.assertTrue(
        factory.accept(identifier, Collections.emptyMap()).get().requiredStateKeys().stream()
            .anyMatch(key -> key.getKey().equals("paimon_table_creation_time")));
    Assert.assertTrue(
        factory.accept(identifier, Collections.emptyMap()).get().requiredStateKeys().stream()
            .anyMatch(
                key -> key.getKey().equals(DefaultTableRuntime.LEGACY_COMMIT_GUARD_KEY.getKey())));
  }

  @Test
  public void testInitializeLifecyclePluginsRegistersRequiredStatesWithoutDuplicates() {
    StateKey<String> customStateKey =
        StateKey.stateKey("custom_lifecycle_state").jsonType(String.class).defaultValue("default");
    FormatLifecyclePlugin paimonPlugin = Mockito.mock(FormatLifecyclePlugin.class);
    Mockito.when(paimonPlugin.name()).thenReturn("custom-paimon");
    Mockito.when(paimonPlugin.supportedFormats())
        .thenReturn(Collections.singleton(TableFormat.PAIMON));
    Mockito.when(paimonPlugin.requiredStates(TableFormat.PAIMON))
        .thenReturn(Collections.singletonList(customStateKey));

    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    factory.initializeLifecyclePlugins(
        Arrays.asList(new PaimonFormatLifecyclePlugin(), paimonPlugin));

    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("catalog", "database", "table", TableFormat.PAIMON);
    List<StateKey<?>> states =
        factory.accept(identifier, Collections.emptyMap()).get().requiredStateKeys();
    long creationKeyCount =
        states.stream()
            .filter(key -> key.getKey().equals(PaimonTableCreationTime.KEY.getKey()))
            .count();
    long customKeyCount =
        states.stream().filter(key -> key.getKey().equals(customStateKey.getKey())).count();
    Assert.assertEquals(1L, creationKeyCount);
    Assert.assertEquals(1L, customKeyCount);
  }

  @Test
  public void testInitializeLifecyclePluginsRejectsDuplicateStateKeys() {
    FormatLifecyclePlugin duplicatePlugin = Mockito.mock(FormatLifecyclePlugin.class);
    Mockito.when(duplicatePlugin.name()).thenReturn("duplicate-paimon");
    Mockito.when(duplicatePlugin.supportedFormats())
        .thenReturn(Collections.singleton(TableFormat.PAIMON));
    Mockito.when(duplicatePlugin.requiredStates(TableFormat.PAIMON))
        .thenReturn(Collections.singletonList(PaimonTableCreationTime.KEY));

    DefaultTableRuntimeFactory factory = new DefaultTableRuntimeFactory();
    factory.initializeLifecyclePlugins(Collections.singletonList(duplicatePlugin));

    ServerTableIdentifier identifier =
        ServerTableIdentifier.of("catalog", "database", "table", TableFormat.PAIMON);
    Assert.assertThrows(
        IllegalStateException.class,
        () -> factory.accept(identifier, Collections.emptyMap()).get().requiredStateKeys());
  }
}
