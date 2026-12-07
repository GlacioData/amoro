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

package org.apache.amoro.maintainer;

import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.TableConfiguration;

import java.util.Collections;
import java.util.Iterator;
import java.util.ServiceLoader;
import java.util.Set;

/**
 * SPI allowing format-owned maintenance processes to build a {@link TableMaintainerContext} without
 * importing AMS-internal runtime classes.
 */
public interface TableMaintainerContextProvider {

  /** Creates a maintainer context backed by the given {@link TableRuntime}. */
  TableMaintainerContext create(TableRuntime tableRuntime);

  /**
   * Resolves a {@link TableMaintainerContext} via {@link ServiceLoader}, falling back to a minimal
   * configuration-only context when running outside AMS.
   */
  static TableMaintainerContext createContext(TableRuntime tableRuntime) {
    ServiceLoader<TableMaintainerContextProvider> loader =
        ServiceLoader.load(TableMaintainerContextProvider.class);
    Iterator<TableMaintainerContextProvider> iterator = loader.iterator();
    if (!iterator.hasNext()) {
      return fallbackContext(tableRuntime);
    }
    TableMaintainerContextProvider provider = iterator.next();
    if (iterator.hasNext()) {
      throw new IllegalStateException(
          "Multiple TableMaintainerContextProvider SPI implementations registered");
    }
    return provider.create(tableRuntime);
  }

  /** Creates a lightweight configuration-only context for unit tests without AMS runtime. */
  @SuppressWarnings("deprecation")
  static TableMaintainerContext fallbackContext(TableRuntime tableRuntime) {
    TableConfiguration resolved =
        tableRuntime == null ? null : tableRuntime.getTableConfiguration();
    TableConfiguration config = resolved != null ? resolved : new TableConfiguration();
    return new TableMaintainerContext() {
      @Override
      public TableConfiguration getTableConfiguration() {
        return config;
      }

      @Override
      public MaintainerMetrics getMetrics() {
        return MaintainerMetrics.NOOP;
      }

      @Override
      public OptimizingInfo getOptimizingInfo() {
        return OptimizingInfo.EMPTY;
      }

      @Override
      public Set<String> getHiveLocationPaths() {
        return Collections.emptySet();
      }
    };
  }
}
