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

import org.apache.amoro.Action;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableRuntimeStore;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

public abstract class AbstractTableRuntime extends PersistentBase implements TableRuntime {

  private final TableRuntimeStore store;
  private volatile Supplier<List<TableProcessStore>> processStateReader = Collections::emptyList;

  protected AbstractTableRuntime(TableRuntimeStore store) {
    this.store = store;
  }

  public void bindProcessStateReader(Supplier<List<TableProcessStore>> reader) {
    this.processStateReader = reader == null ? Collections::emptyList : reader;
  }

  public TableRuntimeStore store() {
    return store;
  }

  @Override
  public ServerTableIdentifier getTableIdentifier() {
    return store().getTableIdentifier();
  }

  @Override
  public TableConfiguration getTableConfiguration() {
    return TableConfigurations.parseTableConfig(store().getTableConfig());
  }

  @Override
  public Map<String, String> getTableConfig() {
    return store().getTableConfig();
  }

  @Override
  public <T> T getState(StateKey<T> key) {
    return store().getState(key);
  }

  @Override
  public <T> void updateState(StateKey<T> key, Function<T, T> updater) {
    store().begin().updateState(key, updater).commit();
  }

  /** Returns an unmodifiable snapshot of active control-plane process stores for this table. */
  @Override
  public List<TableProcessStore> getProcessStates() {
    List<TableProcessStore> states = processStateReader.get();
    if (states == null || states.isEmpty()) {
      return Collections.emptyList();
    }
    List<TableProcessStore> snapshot = new ArrayList<>(states.size());
    for (TableProcessStore processStore : states) {
      if (processStore != null) {
        snapshot.add(processStore);
      }
    }
    return snapshot.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(snapshot);
  }

  @Override
  public List<TableProcessStore> getProcessStates(Action action) {
    if (action == null) {
      return Collections.emptyList();
    }
    List<TableProcessStore> states = getProcessStates();
    if (states.isEmpty()) {
      return Collections.emptyList();
    }
    List<TableProcessStore> filtered = new ArrayList<>(states.size());
    for (TableProcessStore processStore : states) {
      if (action.equals(processStore.getAction())) {
        filtered.add(processStore);
      }
    }
    return filtered.isEmpty() ? Collections.emptyList() : Collections.unmodifiableList(filtered);
  }

  @Override
  public String getGroupName() {
    return store().getGroupName();
  }

  public int getStatusCode() {
    return store().getStatusCode();
  }

  @Override
  public void dispose() {
    store().dispose();
  }
}
