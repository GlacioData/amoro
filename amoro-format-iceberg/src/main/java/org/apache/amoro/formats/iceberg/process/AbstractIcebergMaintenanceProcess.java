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

package org.apache.amoro.formats.iceberg.process;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.formats.iceberg.maintainer.IcebergTableMaintainerProvider;
import org.apache.amoro.maintainer.TableMaintainer;
import org.apache.amoro.maintainer.TableMaintainerContextProvider;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.LocalProcess;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.table.TableCleanupState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

/** Shared skeleton for stateless local Iceberg/Mixed maintenance processes. */
abstract class AbstractIcebergMaintenanceProcess extends TableProcess implements LocalProcess {

  private static final Logger LOG =
      LoggerFactory.getLogger(AbstractIcebergMaintenanceProcess.class);
  private static final IcebergTableMaintainerProvider MAINTAINER_PROVIDER =
      new IcebergTableMaintainerProvider();

  protected volatile Map<String, String> summary = Maps.newLinkedHashMap();

  protected AbstractIcebergMaintenanceProcess(TableRuntime tableRuntime, ExecuteEngine engine) {
    super(tableRuntime, engine);
  }

  @Override
  public String tag() {
    return getAction().getName().toLowerCase(Locale.ROOT);
  }

  @Override
  public final void run() {
    try {
      AmoroTable<?> amoroTable = tableRuntime.loadTable();
      TableMaintainer maintainer =
          MAINTAINER_PROVIDER.create(
              amoroTable, TableMaintainerContextProvider.createContext(tableRuntime));
      executeMaintenance(maintainer);
    } catch (Throwable t) {
      LOG.error(
          "Unexpected {} maintenance error for table {}",
          getAction().getName(),
          tableRuntime.getTableIdentifier(),
          t);
      throw new RuntimeException(t);
    }
  }

  protected abstract void executeMaintenance(TableMaintainer maintainer);

  protected final void recordCleanupTimestamp(
      Function<TableCleanupState, TableCleanupState> updater) {
    tableRuntime.updateState(TableCleanupState.KEY, updater);
  }

  @Override
  public Map<String, String> getProcessParameters() {
    return Maps.newHashMap();
  }

  @Override
  public Map<String, String> getSummary() {
    return summary;
  }
}
