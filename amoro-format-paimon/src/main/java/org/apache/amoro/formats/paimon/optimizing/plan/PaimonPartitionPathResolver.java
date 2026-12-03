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

package org.apache.amoro.formats.paimon.optimizing.plan;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InternalRowPartitionComputer;
import org.apache.paimon.utils.PartitionPathUtils;
import org.apache.paimon.utils.SerializationUtils;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

/** Single-planner-invocation cache of formatted partition paths. */
final class PaimonPartitionPathResolver {
  private final InternalRowPartitionComputer computer;
  private final Map<BinaryRow, String> rows = new HashMap<>();
  private final Map<ByteBuffer, String> encoded = new HashMap<>();

  PaimonPartitionPathResolver(FileStoreTable table) {
    RowType type = table.schema().logicalPartitionType();
    if (type.getFieldCount() == 0) {
      this.computer = null;
    } else {
      // Paimon 1.4.2 CoreOptions#legacyPartitionName defaults to true; honor table configuration.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-api/src/main/java/org/apache/paimon/CoreOptions.java#L487-L493
      CoreOptions options = new CoreOptions(table.options());
      this.computer =
          new InternalRowPartitionComputer(
              options.partitionDefaultName(),
              type,
              type.getFieldNames().toArray(new String[0]),
              options.legacyPartitionName());
    }
  }

  String resolve(BinaryRow partition) {
    if (computer == null || partition == null) {
      return "";
    }
    String path = rows.get(partition);
    if (path == null) {
      path = PartitionPathUtils.generatePartitionPath(computer.generatePartValues(partition));
      rows.put(partition.copy(), path);
    }
    return path;
  }

  String resolve(byte[] partition) {
    if (computer == null || partition == null) {
      return "";
    }
    String path = encoded.get(ByteBuffer.wrap(partition));
    if (path == null) {
      byte[] owned = partition.clone();
      BinaryRow decoded = SerializationUtils.deserializeBinaryRow(owned);
      path = PartitionPathUtils.generatePartitionPath(computer.generatePartValues(decoded));
      encoded.put(ByteBuffer.wrap(owned).asReadOnlyBuffer(), path);
    }
    return path;
  }
}
