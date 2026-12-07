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

import org.apache.amoro.TableRuntime;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.maintainer.TableMaintainerContextProvider;
import org.apache.amoro.server.table.DefaultTableRuntime;

/**
 * {@link TableMaintainerContextProvider} SPI implementation backed by {@link DefaultTableRuntime}
 * and production {@link org.apache.amoro.server.controlplane.persistence.VersionPinStore}.
 */
public final class DefaultTableMaintainerContextProvider implements TableMaintainerContextProvider {

  @Override
  public TableMaintainerContext create(TableRuntime tableRuntime) {
    if (tableRuntime instanceof DefaultTableRuntime) {
      return new DefaultTableMaintainerContext((DefaultTableRuntime) tableRuntime);
    }
    return TableMaintainerContextProvider.fallbackContext(tableRuntime);
  }
}
