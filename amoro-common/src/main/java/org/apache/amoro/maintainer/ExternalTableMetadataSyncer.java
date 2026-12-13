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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Iterator;
import java.util.ServiceLoader;

/**
 * SPI for persisting synchronized metadata from format-owned maintenance processes back into AMS
 * metadata storage.
 */
public interface ExternalTableMetadataSyncer {

  /** Persist or update synchronized metadata for an external table. */
  void sync(ExternalTableMetadataSnapshot snapshot);

  /**
   * Persist only if the snapshot matches the trusted target table and the caller still owns the
   * expected shard epoch. Implementations must enforce the fence in the write transaction.
   */
  default void syncFenced(
      long expectedTableId, long expectedShardEpoch, ExternalTableMetadataSnapshot snapshot) {
    throw new UnsupportedOperationException("Fenced metadata sync is required");
  }

  /** Require exactly one provider and propagate any failure to enforce the fence. */
  static void syncFencedWithRegistered(
      long expectedTableId, long expectedShardEpoch, ExternalTableMetadataSnapshot snapshot) {
    Iterator<ExternalTableMetadataSyncer> providers =
        ServiceLoader.load(ExternalTableMetadataSyncer.class).iterator();
    if (!providers.hasNext()) {
      throw new IllegalStateException(
          "No ExternalTableMetadataSyncer SPI implementation registered");
    }
    ExternalTableMetadataSyncer syncer = providers.next();
    if (providers.hasNext()) {
      throw new IllegalStateException(
          "Multiple ExternalTableMetadataSyncer SPI implementations registered");
    }
    syncer.syncFenced(expectedTableId, expectedShardEpoch, snapshot);
  }

  /** Dispatches {@code snapshot} to the AMS-registered syncer when running inside AMS. */
  static void syncWithRegistered(ExternalTableMetadataSnapshot snapshot) {
    Logger log = LoggerFactory.getLogger(ExternalTableMetadataSyncer.class);
    ServiceLoader<ExternalTableMetadataSyncer> loader =
        ServiceLoader.load(ExternalTableMetadataSyncer.class);
    Iterator<ExternalTableMetadataSyncer> iterator = loader.iterator();
    if (!iterator.hasNext()) {
      log.warn(
          "No ExternalTableMetadataSyncer SPI registered; skipping metadata persistence for {}",
          snapshot.getTableIdentifier());
      return;
    }
    ExternalTableMetadataSyncer syncer = iterator.next();
    if (iterator.hasNext()) {
      throw new IllegalStateException(
          "Multiple ExternalTableMetadataSyncer SPI implementations registered");
    }
    syncer.sync(snapshot);
  }
}
