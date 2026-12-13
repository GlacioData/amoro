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

package org.apache.amoro.controlplane.spi;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.table.StateKey;

import java.util.Map;
import java.util.function.Function;

/**
 * Restricted, strictly read-only and shard-epoch-fenced execution context supplied to {@link
 * LocalActionTask#execute(LocalActionExecutionContext)}. Never exposes raw {@code TableRuntime}.
 */
public interface LocalActionExecutionContext {

  ServerTableIdentifier getTableIdentifier();

  TableConfiguration getTableConfiguration();

  Map<String, String> getTableConfig();

  AmoroTable<?> loadTable();

  TableMaintainerContext getMaintainerContext();

  long getProcessId();

  long getExpectedShardEpoch();

  /** Context-bound fenced metadata sync validating {@code snapshot.tableId == tableId}. */
  void syncExternalTableMetadata(ExternalTableMetadataSnapshot snapshot);

  /**
   * Context-bound fenced format state write (e.g., {@code PaimonTableCreationTime.KEY}); propagates
   * shard-epoch conflicts.
   */
  <T> void updateFormatStateFenced(StateKey<T> stateKey, Function<T, T> updater);

  boolean isCancelled();
}
