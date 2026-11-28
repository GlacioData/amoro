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

package org.apache.amoro.formats.paimon.optimizing.primary;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.utils.SerializationUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;

/** Scan-owned partition rows and serialized bytes shared across physical buckets. */
final class PartitionInternPool {
  private final Map<BinaryRow, PartitionIdentity> partitions = new HashMap<>();
  private final BucketKey probe = new BucketKey(null, 0);

  PartitionIdentity intern(BinaryRow partition) {
    PartitionIdentity identity = partitions.get(partition);
    if (identity == null) {
      identity = new PartitionIdentity(partition);
      partitions.put(identity.row, identity);
    }
    return identity;
  }

  <T> T bucket(
      Map<BucketKey, T> buckets,
      BinaryRow partition,
      int bucket,
      BiFunction<PartitionIdentity, Integer, T> create) {
    probe.partition = partition;
    probe.bucket = bucket;
    T existing = buckets.get(probe);
    probe.partition = null;
    if (existing != null) {
      return existing;
    }
    PartitionIdentity identity = intern(partition);
    T value = create.apply(identity, bucket);
    buckets.put(new BucketKey(identity.row, bucket), value);
    return value;
  }

  Set<BinaryRow> partitions() {
    return partitions.keySet();
  }

  static final class PartitionIdentity {
    final BinaryRow row;
    final byte[] bytes;

    private PartitionIdentity(BinaryRow partition) {
      this.row = partition.copy();
      this.bytes = SerializationUtils.serializeBinaryRow(this.row);
    }
  }

  /** Only the pool's private lookup probe is mutable; map entries own their partition reference. */
  static final class BucketKey {
    private BinaryRow partition;
    private int bucket;

    BucketKey(BinaryRow partition, int bucket) {
      this.partition = partition;
      this.bucket = bucket;
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (!(other instanceof BucketKey)) {
        return false;
      }
      BucketKey that = (BucketKey) other;
      return bucket == that.bucket && partition.equals(that.partition);
    }

    @Override
    public int hashCode() {
      return 31 * partition.hashCode() + bucket;
    }
  }
}
