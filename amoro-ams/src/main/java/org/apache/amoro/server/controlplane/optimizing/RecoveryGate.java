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

package org.apache.amoro.server.controlplane.optimizing;

import java.util.Objects;

/** Lease and retry state for one table process at a shard epoch. */
final class RecoveryGate {
  final long generation;
  boolean running;
  volatile boolean replay;
  int failures;
  long retryAt;

  RecoveryGate(long generation) {
    this.generation = generation;
  }

  static final class Key {
    final long tableId;
    final long pid;
    final long epoch;

    Key(long tableId, long pid, long epoch) {
      this.tableId = tableId;
      this.pid = pid;
      this.epoch = epoch;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof Key)) {
        return false;
      }
      Key key = (Key) other;
      return tableId == key.tableId && pid == key.pid && epoch == key.epoch;
    }

    @Override
    public int hashCode() {
      return Objects.hash(tableId, pid, epoch);
    }
  }
}
