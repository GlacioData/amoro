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

import org.apache.amoro.server.persistence.BucketIdCount;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.extension.InListExtendedLanguageDriver;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Lang;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.ResultMap;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.type.JdbcType;

import java.util.ArrayList;
import java.util.List;

public interface TableRuntimeMapper {
  String TABLE_NAME = "table_runtime";
  int BUCKET_RUNTIME_PAGE_SIZE = 1024;

  /* ---------- insert ---------- */
  @Insert(
      "INSERT INTO "
          + TABLE_NAME
          + " (table_id, group_name, status_code, table_config, table_summary, bucket_id, state_version, shard_epoch) "
          + "VALUES (#{tableId}, #{groupName}, #{statusCode}, "
          + "#{tableConfig,typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}, "
          + "#{tableSummary,typeHandler=org.apache.amoro.server.persistence.converter.JsonObjectConverter}, "
          + "#{bucketId, jdbcType=VARCHAR}, #{stateVersion}, #{shardEpoch})")
  int insertRuntime(TableRuntimeMeta meta);

  /** Legacy callers share the version-advancing runtime update. */
  default int updateRuntime(TableRuntimeMeta meta) {
    return updateRuntimeIfVersion(meta, meta.getShardEpoch(), meta.getStateVersion());
  }

  @Update(
      "UPDATE table_runtime SET group_name = #{meta.groupName}, status_code = #{meta.statusCode}, "
          + "status_code_update_time = #{meta.statusCodeUpdateTime, typeHandler=org.apache.amoro.server.persistence.converter.Long2TsConverter}, "
          + "table_config = #{meta.tableConfig,typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}, "
          + "table_summary = #{meta.tableSummary,typeHandler=org.apache.amoro.server.persistence.converter.JsonObjectConverter}, "
          + "bucket_id = #{meta.bucketId, jdbcType=VARCHAR}, state_version = state_version + 1 "
          + "WHERE table_id = #{meta.tableId} AND shard_epoch = #{expectedShardEpoch} "
          + "AND state_version = #{expectedStateVersion}")
  int updateRuntimeIfVersion(
      @Param("meta") TableRuntimeMeta meta,
      @Param("expectedShardEpoch") long expectedShardEpoch,
      @Param("expectedStateVersion") long expectedStateVersion);

  @Update(
      "UPDATE table_runtime SET shard_epoch = #{newShardEpoch}, state_version = state_version + 1 "
          + "WHERE table_id = #{tableId} AND shard_epoch = #{expectedShardEpoch}")
  int updateShardEpochIfMatch(
      @Param("tableId") long tableId,
      @Param("expectedShardEpoch") long expectedShardEpoch,
      @Param("newShardEpoch") long newShardEpoch);

  /** Locks the runtime row through the caller's transaction. */
  @Update("UPDATE table_runtime SET shard_epoch = shard_epoch WHERE table_id = #{tableId}")
  void lockRuntimeRow(@Param("tableId") long tableId);

  /**
   * Locks the runtime row only when the table is still owned at the expected shard epoch. Callers
   * must assert {@code affectedRows == 1} inside the same transaction before mutating child rows.
   *
   * <p>Uses {@code SELECT 1 ... FOR UPDATE} on MySQL and PostgreSQL so MySQL Connector/J {@code
   * useAffectedRows=true} never misreports a matched lock as {@code 0}, and a no-op {@code UPDATE}
   * on Derby (where {@code FOR UPDATE} cursors release row locks under read-committed scans).
   */
  default int lockTableRuntimeAtEpoch(long tableId, long expectedShardEpoch) {
    Integer locked = lockTableRuntimeAtEpochInternal(tableId, expectedShardEpoch);
    return locked == null ? 0 : locked;
  }

  @Select(
      value =
          "SELECT 1 FROM "
              + TABLE_NAME
              + " WHERE table_id = #{tableId} AND shard_epoch = #{expectedShardEpoch} FOR UPDATE",
      databaseId = "mysql")
  @Select(
      value =
          "SELECT 1 FROM "
              + TABLE_NAME
              + " WHERE table_id = #{tableId} AND shard_epoch = #{expectedShardEpoch} FOR UPDATE",
      databaseId = "postgres")
  @Update(
      "UPDATE "
          + TABLE_NAME
          + " SET shard_epoch = shard_epoch "
          + "WHERE table_id = #{tableId} AND shard_epoch = #{expectedShardEpoch}")
  @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
  Integer lockTableRuntimeAtEpochInternal(
      @Param("tableId") long tableId, @Param("expectedShardEpoch") long expectedShardEpoch);

  @Select("SELECT shard_epoch FROM table_runtime WHERE table_id = #{tableId}")
  Long selectShardEpoch(@Param("tableId") long tableId);

  /**
   * Sets bucket_id only when it is still null. Avoids overwriting status/config/summary with stale
   * snapshots from a prior read.
   */
  @Update(
      "UPDATE "
          + TABLE_NAME
          + " SET bucket_id = #{bucketId, jdbcType=VARCHAR}, state_version = state_version + 1 "
          + "WHERE table_id = #{tableId} AND bucket_id IS NULL")
  int updateBucketIdIfNull(@Param("tableId") Long tableId, @Param("bucketId") String bucketId);

  /** Advances the version of the transaction's working snapshot after updating the row. */
  default int completeSkippedRuntime(TableRuntimeMeta meta, int expectedStatus) {
    int updated = completeSkippedRuntimeIfVersion(meta, expectedStatus);
    if (updated == 1) {
      meta.setStateVersion(meta.getStateVersion() + 1);
    }
    return updated;
  }

  /** Completes a skip without overwriting concurrently updated configuration or group. */
  @Update(
      "UPDATE table_runtime SET status_code = #{meta.statusCode}, "
          + "status_code_update_time = #{meta.statusCodeUpdateTime, typeHandler=org.apache.amoro.server.persistence.converter.Long2TsConverter}, "
          + "table_summary = #{meta.tableSummary,typeHandler=org.apache.amoro.server.persistence.converter.JsonObjectConverter}, "
          + "state_version = state_version + 1 "
          + "WHERE table_id = #{meta.tableId} AND status_code = #{expectedStatus} "
          + "AND shard_epoch = #{meta.shardEpoch} AND state_version = #{meta.stateVersion}")
  int completeSkippedRuntimeIfVersion(
      @Param("meta") TableRuntimeMeta meta, @Param("expectedStatus") int expectedStatus);

  /* ---------- delete ---------- */
  @Delete("DELETE FROM " + TABLE_NAME + " WHERE table_id = #{tableId}")
  int deleteRuntime(@Param("tableId") Long tableId);

  /* ---------- select ---------- */
  @Select("SELECT " + SELECT_COLS + "FROM " + TABLE_NAME + " WHERE table_id = #{tableId}")
  @Results(
      id = "tableRuntimeMeta",
      value = {
        @Result(column = "group_name", property = "groupName"),
        @Result(column = "status_code", property = "statusCode"),
        @Result(
            column = "status_code_update_time",
            property = "statusCodeUpdateTime",
            typeHandler = org.apache.amoro.server.persistence.converter.Long2TsConverter.class,
            jdbcType = JdbcType.TIMESTAMP),
        @Result(
            column = "table_config",
            property = "tableConfig",
            typeHandler = org.apache.amoro.server.persistence.converter.Map2StringConverter.class,
            jdbcType = JdbcType.VARCHAR),
        @Result(
            column = "table_summary",
            property = "tableSummary",
            typeHandler = org.apache.amoro.server.persistence.converter.JsonObjectConverter.class,
            jdbcType = JdbcType.VARCHAR),
        @Result(column = "table_id", property = "tableId"),
        @Result(column = "bucket_id", property = "bucketId"),
        @Result(column = "state_version", property = "stateVersion"),
        @Result(column = "shard_epoch", property = "shardEpoch")
      })
  TableRuntimeMeta selectRuntime(@Param("tableId") Long tableId);

  String SELECT_COLS =
      " table_id, group_name, status_code, status_code_update_time, table_config, table_summary, bucket_id, state_version, shard_epoch ";

  @Select("SELECT " + SELECT_COLS + "FROM " + TABLE_NAME)
  @ResultMap("tableRuntimeMeta")
  List<TableRuntimeMeta> selectAllRuntimes();

  /**
   * Loads the assigned bucket runtimes with bounded queries for the existing service callers.
   *
   * @param includeNullBucketId false = only rows with bucket_id in list (master-slave); true = also
   *     include bucket_id IS NULL (e.g. for non-master-slave compatibility)
   */
  default List<TableRuntimeMeta> selectRuntimesByBucketIds(
      List<String> bucketIds, boolean includeNullBucketId) {
    List<TableRuntimeMeta> runtimes = new ArrayList<>();
    // Table identifiers are generated positive IDs.
    long afterTableId = 0L;
    while (true) {
      List<TableRuntimeMeta> page =
          selectRuntimesByBucketIdsAfterId(
              bucketIds, includeNullBucketId, afterTableId, BUCKET_RUNTIME_PAGE_SIZE);
      runtimes.addAll(page);
      if (page.size() < BUCKET_RUNTIME_PAGE_SIZE) {
        return runtimes;
      }
      afterTableId = page.get(page.size() - 1).getTableId();
    }
  }

  @Select(
      "<script>"
          + "<bind name='isDerby' value=\"_databaseId == 'derby'\"/>"
          + "SELECT "
          + SELECT_COLS
          + "FROM table_runtime WHERE table_id &gt; #{afterTableId} "
          + "AND <choose>"
          + "<when test='bucketIds != null and !bucketIds.isEmpty()'> (bucket_id IN "
          + "<foreach item='bucket' collection='bucketIds' open='(' separator=',' close=')'>"
          + "#{bucket}"
          + "</foreach>"
          + "<if test='includeNullBucketId'> OR bucket_id IS NULL </if>) </when>"
          + "<when test='includeNullBucketId'> bucket_id IS NULL </when>"
          + "<otherwise> 1 = 0 </otherwise>"
          + "</choose> ORDER BY table_id ASC "
          + "<choose>"
          + "<when test='isDerby'> FETCH FIRST #{limit} ROWS ONLY </when>"
          + "<otherwise> LIMIT #{limit} </otherwise>"
          + "</choose></script>")
  @ResultMap("tableRuntimeMeta")
  List<TableRuntimeMeta> selectRuntimesByBucketIdsAfterId(
      @Param("bucketIds") List<String> bucketIds,
      @Param("includeNullBucketId") boolean includeNullBucketId,
      @Param("afterTableId") long afterTableId,
      @Param("limit") int limit);

  @Select(
      "<script>"
          + "<bind name=\"isMySQL\" value=\"_databaseId == 'mysql'\" />"
          + "<bind name=\"isPostgreSQL\" value=\"_databaseId == 'postgres'\" />"
          + "<bind name=\"isDerby\" value=\"_databaseId == 'derby'\" />"
          + "SELECT r.table_id, group_name, status_code, status_code_update_time, table_config, table_summary, bucket_id, state_version, shard_epoch FROM "
          + TABLE_NAME
          + " r JOIN table_identifier i "
          + " ON r.table_id = i.table_id "
          + "/* Debug: ${_databaseId} */"
          + "WHERE 1=1 "
          + "<if test='groupName != null'> AND r.group_name = #{groupName} </if> "
          + "<if test='fuzzyDbName != null and isMySQL'> AND i.db_name like CONCAT('%', #{fuzzyDbName, jdbcType=VARCHAR}, '%') </if>"
          + "<if test='fuzzyDbName != null and (isPostgreSQL or isDerby)'> AND i.db_name like '%' || #{fuzzyDbName, jdbcType=VARCHAR} || '%' </if>"
          + "<if test='fuzzyTableName != null and isMySQL'> AND i.table_name like CONCAT('%', #{fuzzyTableName, jdbcType=VARCHAR}, '%') </if>"
          + "<if test='fuzzyTableName != null and (isPostgreSQL or isDerby)'> AND i.table_name like '%' || #{fuzzyTableName, jdbcType=VARCHAR} || '%' </if>"
          + "<if test='statusCodeFilter != null and statusCodeFilter.size() > 0'>"
          + "AND status_code IN ("
          + "<foreach item='item' collection='statusCodeFilter' separator=','>"
          + "#{item}"
          + "</foreach> ) </if>"
          + "ORDER BY status_code, status_code_update_time DESC "
          + "</script>")
  @ResultMap("tableRuntimeMeta")
  List<TableRuntimeMeta> queryForGroups(
      @Param("groupName") String groupName,
      @Param("fuzzyDbName") String fuzzyDbName,
      @Param("fuzzyTableName") String fuzzyTableName,
      @Param("statusCodeFilter") List<Integer> statusCodeFilter);

  String STATE_TABLE_NAME = "table_runtime_state";

  @Update(
      "UPDATE "
          + STATE_TABLE_NAME
          + " SET state_value = #{stateValue}, state_version = state_version + 1 "
          + " WHERE table_id = #{tableId} AND state_key = #{stateKey}")
  void setStateValue(
      @Param("tableId") long stateId,
      @Param("stateKey") String stateKey,
      @Param("stateValue") String value);

  @Update(
      "UPDATE "
          + STATE_TABLE_NAME
          + " SET state_value = #{stateValue}, state_version = state_version + 1 "
          + " WHERE table_id = #{tableId} AND state_key = #{stateKey}"
          + " AND state_version = #{expectedStateVersion}")
  int setStateValueIfVersion(
      @Param("tableId") long tableId,
      @Param("stateKey") String stateKey,
      @Param("expectedStateVersion") long expectedStateVersion,
      @Param("stateValue") String stateValue);

  /**
   * Lock one table commit state with a real increment so every database reports the matched row.
   */
  @Update(
      "UPDATE table_runtime_state SET state_version = state_version + 1 "
          + "WHERE table_id = #{tableId} AND state_key = #{stateKey}")
  int lockCommitState(@Param("tableId") long tableId, @Param("stateKey") String stateKey);

  String SELECT_STATE =
      "SELECT state_id, table_id, state_key, state_value, state_version FROM "
          + STATE_TABLE_NAME
          + " WHERE table_id = #{tableId} AND state_key = #{stateKey}";

  @Select(SELECT_STATE)
  @Results(
      id = "runtimeState",
      value = {
        @Result(column = "state_id", property = "stateId"),
        @Result(column = "table_id", property = "tableId"),
        @Result(column = "state_key", property = "stateKey"),
        @Result(column = "state_value", property = "stateValue"),
        @Result(column = "state_version", property = "stateVersion"),
      })
  TableRuntimeState getState(@Param("tableId") long tableId, @Param("stateKey") String stateKey);

  @Select(SELECT_STATE)
  @Options(useCache = false, flushCache = Options.FlushCachePolicy.TRUE)
  @ResultMap("runtimeState")
  TableRuntimeState getCurrentState(
      @Param("tableId") long tableId, @Param("stateKey") String stateKey);

  @Select(
      "SELECT state_id, table_id, state_key, state_value, state_version FROM " + STATE_TABLE_NAME)
  @ResultMap("runtimeState")
  List<TableRuntimeState> selectAllStates();

  /**
   * Selects the state rows of the given tables only. The empty-list case is intentionally left
   * invalid (the IN-list language driver renders {@code IN ()}); callers must short-circuit before
   * querying when they hold no table ids.
   */
  @Select(
      "SELECT state_id, table_id, state_key, state_value, state_version FROM "
          + STATE_TABLE_NAME
          + " WHERE table_id IN (#{tableIds::number[]})")
  @Lang(InListExtendedLanguageDriver.class)
  @ResultMap("runtimeState")
  List<TableRuntimeState> selectStatesByTableIds(@Param("tableIds") List<Long> tableIds);

  @Insert(
      "INSERT INTO "
          + STATE_TABLE_NAME
          + " (table_id, state_key, state_value, state_version)"
          + " VALUES "
          + "(#{tableId}, #{stateKey}, #{stateValue}, 0)")
  void saveState(
      @Param("tableId") long tableId,
      @Param("stateKey") String stateKey,
      @Param("stateValue") String stateValue);

  @Delete("DELETE FROM " + STATE_TABLE_NAME + " WHERE state_id = #{stateId}")
  void removeState(@Param("stateId") long stateId);

  @Delete("DELETE FROM " + STATE_TABLE_NAME + " WHERE table_id = #{tableId}")
  void removeAllTableStates(@Param("tableId") long tableId);

  /**
   * Count tables per bucketId. Returns a map where key is bucketId and value is the count of tables
   * for that bucketId. Only counts non-null and non-empty bucketIds.
   */
  @Select(
      "SELECT bucket_id, COUNT(*) as table_count FROM "
          + TABLE_NAME
          + " WHERE bucket_id IS NOT NULL AND bucket_id != '' "
          + "GROUP BY bucket_id")
  @Results({
    @Result(column = "bucket_id", property = "bucketId"),
    @Result(column = "table_count", property = "count")
  })
  List<BucketIdCount> countTablesByBucketId();
}
