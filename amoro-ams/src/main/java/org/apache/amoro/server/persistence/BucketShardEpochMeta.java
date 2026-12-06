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

package org.apache.amoro.server.persistence;

/** The persisted owner and fencing epoch for one bucket. */
public class BucketShardEpochMeta {
  private String clusterName;
  private String bucketId;
  private String ownerNodeKey;
  private long shardEpoch;
  private long updatedAt;

  public String getClusterName() {
    return clusterName;
  }

  public void setClusterName(String clusterName) {
    this.clusterName = clusterName;
  }

  public String getBucketId() {
    return bucketId;
  }

  public void setBucketId(String bucketId) {
    this.bucketId = bucketId;
  }

  public String getOwnerNodeKey() {
    return ownerNodeKey;
  }

  public void setOwnerNodeKey(String ownerNodeKey) {
    this.ownerNodeKey = ownerNodeKey;
  }

  public long getShardEpoch() {
    return shardEpoch;
  }

  public void setShardEpoch(long shardEpoch) {
    this.shardEpoch = shardEpoch;
  }

  public long getUpdatedAt() {
    return updatedAt;
  }

  public void setUpdatedAt(long updatedAt) {
    this.updatedAt = updatedAt;
  }
}
