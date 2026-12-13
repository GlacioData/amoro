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
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.maintainer.ExternalTableMetadataSyncer;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;

import java.util.Objects;

/**
 * {@link ExternalTableMetadataSyncer} SPI implementation persisting {@link
 * ExternalTableMetadataSnapshot}s into AMS {@code table_metadata}.
 */
public final class ExternalTableMetadataSyncerImpl extends PersistentBase
    implements ExternalTableMetadataSyncer {

  @Override
  public void sync(ExternalTableMetadataSnapshot snapshot) {
    Objects.requireNonNull(snapshot, "snapshot must not be null");
    TableMetadata metadata = metadata(snapshot.getTableIdentifier(), snapshot);
    long tableId = snapshot.getTableIdentifier().getId();
    Long updated =
        updateAs(TableMetaMapper.class, mapper -> mapper.updateTableMeta(tableId, metadata));
    if (updated == 0L) {
      doAs(TableMetaMapper.class, mapper -> mapper.insertTableMeta(metadata));
    }
  }

  @Override
  public void syncFenced(
      long expectedTableId, long expectedShardEpoch, ExternalTableMetadataSnapshot snapshot) {
    Objects.requireNonNull(snapshot, "snapshot must not be null");
    ServerTableIdentifier id =
        Objects.requireNonNull(snapshot.getTableIdentifier(), "tableIdentifier must not be null");
    if (!Objects.equals(id.getId(), expectedTableId)) {
      throw new IllegalArgumentException("Snapshot does not belong to table " + expectedTableId);
    }
    // The insert reads its id from the DTO. Do not retain a mutable plugin-owned identifier.
    ServerTableIdentifier target =
        ServerTableIdentifier.of(
            expectedTableId, id.getCatalog(), id.getDatabase(), id.getTableName(), id.getFormat());
    TableMetadata metadata = metadata(target, snapshot);
    new FencedTableTransaction()
        .execute(
            expectedTableId,
            expectedShardEpoch,
            session -> {
              TableMetaMapper mapper = getMapper(session, TableMetaMapper.class);
              if (mapper.updateTableMeta(expectedTableId, metadata) == 0) {
                mapper.insertTableMeta(metadata);
              }
              return null;
            });
  }

  private static TableMetadata metadata(
      ServerTableIdentifier identifier, ExternalTableMetadataSnapshot snapshot) {
    return TableMetadata.fromExternalTable(
        identifier,
        snapshot.getTableLocation(),
        snapshot.getBaseLocation(),
        snapshot.getChangeLocation(),
        snapshot.getPrimaryKey(),
        snapshot.getProperties(),
        snapshot.getSchemaJson(),
        snapshot.getBucketMode(),
        snapshot.getNumBuckets(),
        snapshot.getSnapshotId(),
        snapshot.getTableComment());
  }
}
