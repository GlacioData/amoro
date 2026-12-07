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

package org.apache.amoro.table;

import java.util.Objects;

/** Persisted per-table timestamps of local maintenance cleanup runs. */
public class TableCleanupState {

  public static final StateKey<TableCleanupState> KEY =
      StateKey.stateKey("cleanup_state")
          .jsonType(TableCleanupState.class)
          .defaultValue(new TableCleanupState());

  private long lastOrphanFilesCleanTime;
  private long lastDanglingDeleteFilesCleanTime;
  private long lastDataExpiringTime;
  private long lastSnapshotsExpiringTime;

  public long getLastOrphanFilesCleanTime() {
    return lastOrphanFilesCleanTime;
  }

  public TableCleanupState setLastOrphanFilesCleanTime(long lastOrphanFilesCleanTime) {
    this.lastOrphanFilesCleanTime = lastOrphanFilesCleanTime;
    return this;
  }

  public long getLastDanglingDeleteFilesCleanTime() {
    return lastDanglingDeleteFilesCleanTime;
  }

  public TableCleanupState setLastDanglingDeleteFilesCleanTime(
      long lastDanglingDeleteFilesCleanTime) {
    this.lastDanglingDeleteFilesCleanTime = lastDanglingDeleteFilesCleanTime;
    return this;
  }

  public long getLastDataExpiringTime() {
    return lastDataExpiringTime;
  }

  public TableCleanupState setLastDataExpiringTime(long lastDataExpiringTime) {
    this.lastDataExpiringTime = lastDataExpiringTime;
    return this;
  }

  public long getLastSnapshotsExpiringTime() {
    return lastSnapshotsExpiringTime;
  }

  public TableCleanupState setLastSnapshotsExpiringTime(long lastSnapshotsExpiringTime) {
    this.lastSnapshotsExpiringTime = lastSnapshotsExpiringTime;
    return this;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TableCleanupState)) {
      return false;
    }
    TableCleanupState that = (TableCleanupState) o;
    return lastOrphanFilesCleanTime == that.lastOrphanFilesCleanTime
        && lastDanglingDeleteFilesCleanTime == that.lastDanglingDeleteFilesCleanTime
        && lastDataExpiringTime == that.lastDataExpiringTime
        && lastSnapshotsExpiringTime == that.lastSnapshotsExpiringTime;
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        lastOrphanFilesCleanTime,
        lastDanglingDeleteFilesCleanTime,
        lastDataExpiringTime,
        lastSnapshotsExpiringTime);
  }
}
