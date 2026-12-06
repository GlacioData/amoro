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

package org.apache.amoro.server.persistence.mapper;

import org.apache.amoro.server.persistence.BucketShardEpochMeta;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.ResultMap;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

public interface BucketShardEpochMapper {
  String SELECT_EPOCHS =
      "SELECT cluster_name, bucket_id, owner_node_key, shard_epoch, updated_at FROM bucket_shard_epoch ";

  @Select(SELECT_EPOCHS + "WHERE cluster_name = #{clusterName} AND bucket_id = #{bucketId}")
  @Results(
      id = "bucketShardEpoch",
      value = {
        @Result(column = "cluster_name", property = "clusterName"),
        @Result(column = "bucket_id", property = "bucketId"),
        @Result(column = "owner_node_key", property = "ownerNodeKey"),
        @Result(column = "shard_epoch", property = "shardEpoch"),
        @Result(column = "updated_at", property = "updatedAt"),
      })
  BucketShardEpochMeta selectByClusterAndBucket(
      @Param("clusterName") String clusterName, @Param("bucketId") String bucketId);

  @Select(SELECT_EPOCHS + "WHERE cluster_name = #{clusterName} ORDER BY bucket_id")
  @ResultMap("bucketShardEpoch")
  List<BucketShardEpochMeta> selectByCluster(@Param("clusterName") String clusterName);

  @Insert(
      "INSERT INTO bucket_shard_epoch (cluster_name, bucket_id, owner_node_key, shard_epoch, updated_at) "
          + "VALUES (#{clusterName}, #{bucketId}, #{ownerNodeKey, jdbcType=VARCHAR}, #{shardEpoch}, #{updatedAt})")
  int insertEpochRow(BucketShardEpochMeta meta);

  @Update(
      "UPDATE bucket_shard_epoch SET owner_node_key = #{newOwnerNodeKey, jdbcType=VARCHAR}, "
          + "shard_epoch = shard_epoch + 1, updated_at = #{updatedAt} "
          + "WHERE cluster_name = #{clusterName} AND bucket_id = #{bucketId} "
          + "AND shard_epoch = #{expectedEpoch}")
  int casAssignOwner(
      @Param("clusterName") String clusterName,
      @Param("bucketId") String bucketId,
      @Param("newOwnerNodeKey") String newOwnerNodeKey,
      @Param("expectedEpoch") long expectedEpoch,
      @Param("updatedAt") long updatedAt);
}
