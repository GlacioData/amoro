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

package org.apache.amoro.formats.iceberg;

import org.apache.amoro.TableFormat;
import org.apache.amoro.optimizing.plan.AbstractOptimizingEvaluator;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableRuntimeSupport;
import org.apache.amoro.utils.TablePropertyUtil;

import javax.annotation.Nullable;

import java.util.Map;

/** Runtime codec shared by Iceberg and the Iceberg-backed Mixed formats. */
public class IcebergRuntimeSupport implements TableRuntimeSupport {
  private final StateKey<AbstractOptimizingEvaluator.PendingInput> pendingInputKey =
      StateKey.stateKey("pending_input")
          .jsonType(AbstractOptimizingEvaluator.PendingInput.class)
          .defaultValue(new AbstractOptimizingEvaluator.PendingInput());

  @Nullable private final TableFormat format;

  public IcebergRuntimeSupport() {
    this(null);
  }

  public IcebergRuntimeSupport(@Nullable TableFormat format) {
    this.format = format;
  }

  @Override
  public StateKey<AbstractOptimizingEvaluator.PendingInput> pendingInputKey() {
    return pendingInputKey;
  }

  @Override
  public boolean acceptsRuntime(Map<String, String> properties) {
    // Raw Iceberg catalogs must skip the backing base/change sub-tables of Mixed-Iceberg tables.
    if (format == TableFormat.ICEBERG && properties != null) {
      return !TablePropertyUtil.isMixedTableStore(properties);
    }
    return true;
  }
}
