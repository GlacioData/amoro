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

package org.apache.amoro.server.controlplane.sharding;

import org.apache.amoro.server.persistence.BucketShardEpochMeta;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.BucketShardEpochMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.session.Configuration;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** Publishes bucket ownership and fences the previous owner's table runtimes in one transaction. */
public final class EpochShardCoordinator extends PersistentBase {
  public static final int PAGE_SIZE = 1024;

  public List<BucketShardEpochMeta> getAssignments(String clusterName) {
    return getAs(BucketShardEpochMapper.class, mapper -> mapper.selectByCluster(clusterName));
  }

  public long getAuthoritativeEpoch(String clusterName, String bucketId) {
    BucketShardEpochMeta assignment = getAssignment(clusterName, bucketId);
    return assignment == null ? 0 : assignment.getShardEpoch();
  }

  public boolean verifyNodeOwnsBucket(
      String clusterName, String bucketId, String nodeKey, long expectedEpoch) {
    BucketShardEpochMeta assignment = getAssignment(clusterName, bucketId);
    return nodeKey != null
        && assignment != null
        && assignment.getShardEpoch() == expectedEpoch
        && nodeKey.equals(assignment.getOwnerNodeKey());
  }

  /**
   * Transfers or revokes ownership. An absent bucket is treated as unowned at epoch zero.
   *
   * @return whether the expected owner and epoch matched
   */
  public boolean transferBucket(
      String clusterName, String bucketId, String oldOwner, String newOwner, long expectedEpoch) {
    return updateAs(
            BucketShardEpochMapper.class,
            mapper -> {
              BucketShardEpochMeta assignment =
                  mapper.selectByClusterAndBucket(clusterName, bucketId);
              if (assignment == null) {
                if (oldOwner != null || expectedEpoch != 0) {
                  return 0;
                }
                BucketShardEpochMeta initial = new BucketShardEpochMeta();
                initial.setClusterName(clusterName);
                initial.setBucketId(bucketId);
                initial.setUpdatedAt(System.currentTimeMillis());
                mapper.insertEpochRow(initial);
              } else if (assignment.getShardEpoch() != expectedEpoch
                  || !Objects.equals(assignment.getOwnerNodeKey(), oldOwner)) {
                return 0;
              }
              int changed =
                  mapper.casAssignOwner(
                      clusterName, bucketId, newOwner, expectedEpoch, System.currentTimeMillis());
              if (changed == 1) {
                advanceTableEpochs(bucketId, Math.addExact(expectedEpoch, 1));
              }
              return changed;
            })
        == 1;
  }

  private BucketShardEpochMeta getAssignment(String clusterName, String bucketId) {
    return getAs(
        BucketShardEpochMapper.class,
        mapper -> mapper.selectByClusterAndBucket(clusterName, bucketId));
  }

  private void advanceTableEpochs(String bucketId, long epoch) {
    Configuration configuration = SqlSessionFactoryProvider.getInstance().get().getConfiguration();
    synchronized (configuration) {
      if (!configuration.hasMapper(ShardRuntimeEpochMapper.class)) {
        configuration.addMapper(ShardRuntimeEpochMapper.class);
      }
    }

    long cursor = 0;
    List<String> buckets = Collections.singletonList(bucketId);
    List<TableRuntimeMeta> page;
    do {
      long afterId = cursor;
      page =
          getAs(
              TableRuntimeMapper.class,
              mapper ->
                  mapper.selectRuntimesByBucketIdsAfterId(buckets, false, afterId, PAGE_SIZE));
      if (page.isEmpty()) {
        return;
      }
      long lastId = page.get(page.size() - 1).getTableId();
      doAs(
          ShardRuntimeEpochMapper.class,
          mapper -> mapper.advanceShardEpochMonotonic(bucketId, afterId, lastId, epoch));
      cursor = lastId;
    } while (page.size() == PAGE_SIZE);
  }

  interface ShardRuntimeEpochMapper {
    @Update(
        "UPDATE "
            + TableRuntimeMapper.TABLE_NAME
            + " SET shard_epoch = #{epoch}, state_version = state_version + 1 "
            + "WHERE bucket_id = #{bucketId} AND table_id > #{afterId} AND table_id <= #{lastId} "
            + "AND shard_epoch < #{epoch}")
    void advanceShardEpochMonotonic(
        @Param("bucketId") String bucketId,
        @Param("afterId") long afterId,
        @Param("lastId") long lastId,
        @Param("epoch") long epoch);
  }

  /** Aligns a runtime inserted concurrently with a handoff or assigned from a null bucket. */
  public boolean alignRuntimeEpoch(TableRuntimeMeta runtime, long epoch) {
    return runtime.getShardEpoch() == epoch
        || (runtime.getShardEpoch() < epoch
            && updateAs(
                    TableRuntimeMapper.class,
                    mapper ->
                        mapper.updateShardEpochIfMatch(
                            runtime.getTableId(), runtime.getShardEpoch(), epoch))
                == 1);
  }
}
