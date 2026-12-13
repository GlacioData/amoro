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

import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.persistence.converter.Long2TsConverter;
import org.apache.amoro.server.persistence.converter.Map2StringConverter;
import org.apache.amoro.server.persistence.extension.InListExtendedLanguageDriver;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Lang;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.ResultMap;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.Collection;
import java.util.List;
import java.util.Map;

public interface TableProcessMapper {

  @Delete("DELETE FROM table_process WHERE process_id <= #{processId} AND table_id = #{tableId}")
  void deleteBefore(@Param("tableId") long tableId, @Param("processId") long processId);

  String EXPIRATION_TERMINAL_GUARD =
      " AND (status IN ('SUCCESS', 'CLOSED', 'CANCELED', 'KILLED')"
          + " OR (status = 'FAILED' AND (process_stage = '"
          + TableProcessMeta.FAILED_TERMINAL_STAGE
          + "' OR retry_number &gt;= #{maxRetryTime}))) ";

  // Keep the legacy aliases in sync with ProcessChannelResolver. Derby 10.14 has no REPLACE.
  String OPTIMIZING_ACTION_FILTER =
      " AND (action_class IN ('REWRITE_DATA', 'BUILD_INDEX')"
          + " OR (action_class IS NULL AND UPPER(process_type) IN ("
          + "'MINOR', 'MAJOR', 'FULL', 'REWRITE', 'REWRITE_DATA', 'REWRITE-DATA',"
          + " 'BUILD_INDEX', 'BUILD-INDEX')))";

  String PAGE_LIMIT =
      "<choose>"
          + "<when test=\"_databaseId == 'derby'\">FETCH FIRST #{limit} ROWS ONLY</when>"
          + "<otherwise>LIMIT #{limit}</otherwise>"
          + "</choose>";

  String WITHOUT_OPTIMIZING_DATA =
      " AND NOT EXISTS (SELECT 1 FROM optimizing_process_state s"
          + " WHERE s.process_id = table_process.process_id AND s.table_id = table_process.table_id)"
          + " AND NOT EXISTS (SELECT 1 FROM task_runtime t"
          + " WHERE t.process_id = table_process.process_id AND t.table_id = table_process.table_id)"
          + " AND NOT EXISTS (SELECT 1 FROM optimizing_task_quota q"
          + " WHERE q.process_id = table_process.process_id AND q.table_id = table_process.table_id) ";

  @Select(
      "<script>"
          + "SELECT process_id FROM table_process "
          + "WHERE table_id = #{tableId} AND process_id &lt;= #{maxProcessId}"
          + EXPIRATION_TERMINAL_GUARD
          + "<if test='withoutOptimizingData'>"
          + WITHOUT_OPTIMIZING_DATA
          + "</if>"
          + "ORDER BY process_id ASC "
          + PAGE_LIMIT
          + "</script>")
  List<Long> selectExpiredTerminalIds(
      @Param("tableId") long tableId,
      @Param("maxProcessId") long maxProcessId,
      @Param("maxRetryTime") int maxRetryTime,
      @Param("withoutOptimizingData") boolean withoutOptimizingData,
      @Param("limit") int limit);

  @Delete(
      "<script>"
          + "DELETE FROM table_process WHERE table_id = #{tableId} AND process_id IN "
          + "<foreach collection='processIds' item='id' open='(' separator=',' close=')'>"
          + "#{id}</foreach>"
          + EXPIRATION_TERMINAL_GUARD
          + "<if test='withoutOptimizingData'>"
          + WITHOUT_OPTIMIZING_DATA
          + "</if>"
          + "</script>")
  int deleteExpiredTerminalProcesses(
      @Param("tableId") long tableId,
      @Param("processIds") List<Long> processIds,
      @Param("maxRetryTime") int maxRetryTime,
      @Param("withoutOptimizingData") boolean withoutOptimizingData);

  default void insertProcess(
      long tableId,
      long processId,
      String externalProcessIdentifier,
      ProcessStatus status,
      String processType,
      String processStage,
      String executionEngine,
      int retryNumber,
      long createTime,
      Map<String, String> processParameters,
      Map<String, String> summary) {
    insertProcessWithActionClass(
        tableId,
        processId,
        externalProcessIdentifier,
        status,
        processType,
        processStage,
        executionEngine,
        retryNumber,
        createTime,
        processParameters,
        summary,
        null);
  }

  @Insert(
      "INSERT INTO table_process "
          + "(process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, "
          + "create_time, process_parameters, summary, state_version, action_class) "
          + "VALUES (#{processId}, #{tableId}, #{externalProcessIdentifier, jdbcType=VARCHAR}, #{status}, #{processType}, #{processStage}, "
          + "#{executionEngine}, #{retryNumber}, "
          + "#{createTime, typeHandler=org.apache.amoro.server.persistence.converter.Long2TsConverter}, "
          + "#{processParameters, typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}, "
          + "#{summary, typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}, 0, #{actionClass, jdbcType=VARCHAR})")
  void insertProcessWithActionClass(
      @Param("tableId") long tableId,
      @Param("processId") long processId,
      @Param("externalProcessIdentifier") String externalProcessIdentifier,
      @Param("status") ProcessStatus status,
      @Param("processType") String processType,
      @Param("processStage") String processStage,
      @Param("executionEngine") String executionEngine,
      @Param("retryNumber") int retryNumber,
      @Param("createTime") long createTime,
      @Param("processParameters") Map<String, String> processParameters,
      @Param("summary") Map<String, String> summary,
      @Param("actionClass") String actionClass);

  String UPDATE_PROCESS =
      "UPDATE table_process SET external_process_identifier = #{externalProcessIdentifier, jdbcType=VARCHAR}, "
          + "status = #{status}, "
          + "process_stage = #{processStage}, "
          + "retry_number = #{retryNumber}, "
          + "finish_time = #{finishTime, typeHandler=org.apache.amoro.server.persistence.converter.Long2TsConverter}, "
          + "fail_message = #{failMessage, jdbcType=LONGVARCHAR}, "
          + "process_parameters = #{processParameters, typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}, "
          + "summary = #{summary, typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}, state_version = state_version + 1 ";

  @Update(UPDATE_PROCESS + "WHERE process_id = #{processId} AND table_id = #{tableId}")
  void updateProcess(
      @Param("tableId") long tableId,
      @Param("processId") long processId,
      @Param("externalProcessIdentifier") String externalProcessIdentifier,
      @Param("status") ProcessStatus status,
      @Param("processStage") String processStage,
      @Param("retryNumber") int retryNumber,
      @Param("finishTime") long finishTime,
      @Param("failMessage") String failMessage,
      @Param("processParameters") Map<String, String> processParameters,
      @Param("summary") Map<String, String> summary);

  @Update(
      UPDATE_PROCESS
          + "WHERE process_id = #{processId} AND table_id = #{tableId} "
          + "AND state_version = #{expectedStateVersion}")
  int updateProcessIfVersion(
      @Param("tableId") long tableId,
      @Param("processId") long processId,
      @Param("externalProcessIdentifier") String externalProcessIdentifier,
      @Param("status") ProcessStatus status,
      @Param("processStage") String processStage,
      @Param("retryNumber") int retryNumber,
      @Param("finishTime") long finishTime,
      @Param("failMessage") String failMessage,
      @Param("processParameters") Map<String, String> processParameters,
      @Param("summary") Map<String, String> summary,
      @Param("expectedStateVersion") long expectedStateVersion);

  @Update(
      "UPDATE table_process SET status = 'CLOSED', process_stage = 'committing', "
          + "finish_time = #{finishTime, typeHandler=org.apache.amoro.server.persistence.converter.Long2TsConverter}, "
          + "fail_message = #{reason, jdbcType=LONGVARCHAR}, "
          + "process_parameters = #{parameters,typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}, "
          + "summary = #{summary,typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}, "
          + "state_version = state_version + 1 "
          + "WHERE table_id = #{tableId} AND process_id = #{processId} "
          + "AND status = 'RUNNING' AND process_type = 'FULL' AND execution_engine = 'AMORO' "
          + "AND process_stage = #{expectedStage}")
  int closeSkippedFull(
      @Param("tableId") long tableId,
      @Param("processId") long processId,
      @Param("expectedStage") String expectedStage,
      @Param("finishTime") long finishTime,
      @Param("reason") String reason,
      @Param("parameters") Map<String, String> parameters,
      @Param("summary") Map<String, String> summary);

  @Select(
      "SELECT process_id, process_type, finish_time, state_version, action_class FROM table_process WHERE process_id = "
          + "(SELECT MAX(process_id) FROM table_process WHERE table_id = #{tableId} "
          + "AND status = 'SUCCESS'"
          + OPTIMIZING_ACTION_FILTER
          + ")")
  @ResultMap("tableProcessMap")
  TableProcessMeta latestSuccessfulOptimizingProcess(@Param("tableId") long tableId);

  @Select(
      "SELECT process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, "
          + "create_time, finish_time, fail_message, process_parameters, summary, state_version, action_class "
          + "FROM table_process WHERE process_id = #{processId}")
  @Results(
      id = "tableProcessMap",
      value = {
        @Result(column = "process_id", property = "processId"),
        @Result(column = "table_id", property = "tableId"),
        @Result(column = "external_process_identifier", property = "externalProcessIdentifier"),
        @Result(column = "status", property = "status"),
        @Result(column = "process_type", property = "processType"),
        @Result(column = "process_stage", property = "processStage"),
        @Result(column = "execution_engine", property = "executionEngine"),
        @Result(column = "retry_number", property = "retryNumber"),
        @Result(column = "state_version", property = "stateVersion"),
        @Result(column = "action_class", property = "actionClass"),
        @Result(column = "target_snapshot_id", property = "recoveryTargetSnapshotId"),
        @Result(column = "target_change_snapshot_id", property = "recoveryTargetChangeSnapshotId"),
        @Result(
            column = "create_time",
            property = "createTime",
            typeHandler = Long2TsConverter.class),
        @Result(
            column = "finish_time",
            property = "finishTime",
            typeHandler = Long2TsConverter.class),
        @Result(column = "fail_message", property = "failMessage"),
        @Result(
            column = "process_parameters",
            property = "processParameters",
            typeHandler = Map2StringConverter.class),
        @Result(column = "summary", property = "summary", typeHandler = Map2StringConverter.class)
      })
  TableProcessMeta getProcessMeta(@Param("processId") long processId);

  @Select(
      "SELECT p.*, o.target_snapshot_id, o.target_change_snapshot_id "
          + "FROM table_process p LEFT JOIN optimizing_process_state o "
          + "ON p.process_id = o.process_id AND p.table_id = o.table_id "
          + "WHERE p.process_id = #{processId}")
  @ResultMap("tableProcessMap")
  TableProcessMeta getOptimizingRecoveryMeta(@Param("processId") long processId);

  @Select(
      "<script>"
          + "SELECT process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, "
          + "create_time, finish_time, fail_message, process_parameters, summary, state_version, action_class "
          + "FROM table_process WHERE table_id = #{tableId} "
          + " <if test='processType != null'> AND process_type = #{processType}</if>"
          + " <if test='status != null'> AND status = #{status}</if>"
          + " ORDER BY process_id desc"
          + "</script>")
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> listProcessMeta(
      @Param("tableId") long tableId,
      @Param("processType") String processType,
      @Param("status") ProcessStatus optimizingStatus);

  @Select(
      "<script>"
          + "SELECT process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, "
          + "create_time, finish_time, process_parameters, summary, state_version, action_class "
          + "FROM table_process WHERE table_id = #{tableId} "
          + " <if test='processType != null'> AND process_type = #{processType}</if>"
          + " <if test='status != null'> AND status = #{status}</if>"
          + " ORDER BY process_id desc"
          + "</script>")
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> listProcessMetaWithoutFailMessage(
      @Param("tableId") long tableId,
      @Param("processType") String processType,
      @Param("status") ProcessStatus optimizingStatus);

  String PROCESS_META_COLUMNS =
      "process_id, table_id, external_process_identifier, status, process_type, process_stage, "
          + "execution_engine, retry_number, create_time, finish_time, process_parameters, summary, "
          + "state_version, action_class";

  String OPTIMIZING_HISTORY =
      " FROM table_process WHERE table_id = #{tableId}"
          + OPTIMIZING_ACTION_FILTER
          + "<if test='processType != null'> AND process_type = #{processType}</if>"
          + "<if test='status != null'> AND status = #{status}</if>"
          + " ORDER BY process_id DESC";

  @Select(
      "<script>SELECT "
          + PROCESS_META_COLUMNS
          + ", fail_message"
          + OPTIMIZING_HISTORY
          + "</script>")
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> listOptimizingProcessMeta(
      @Param("tableId") long tableId,
      @Param("processType") String processType,
      @Param("status") ProcessStatus optimizingStatus);

  @Select("<script>SELECT " + PROCESS_META_COLUMNS + OPTIMIZING_HISTORY + "</script>")
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> listOptimizingProcessMetaWithoutFailMessage(
      @Param("tableId") long tableId,
      @Param("processType") String processType,
      @Param("status") ProcessStatus optimizingStatus);

  @Select(
      "SELECT max(process_id) FROM table_process "
          + "WHERE table_id in (#{tables::number[]}) "
          + "GROUP BY table_id ")
  @Lang(InListExtendedLanguageDriver.class)
  List<Long> selectTableMaxProcessIds(@Param("tables") Collection<Long> tables);

  @Select(
      "SELECT max(process_id) FROM table_process "
          + "WHERE table_id in (#{tables::number[]})"
          + OPTIMIZING_ACTION_FILTER
          + " GROUP BY table_id")
  @Lang(InListExtendedLanguageDriver.class)
  List<Long> selectTableMaxOptimizingProcessIds(@Param("tables") Collection<Long> tables);

  /** Resume strictly after the last (table ID, process ID) pair, even within a single table. */
  @Select(
      "<script>SELECT "
          + PROCESS_META_COLUMNS
          + ", fail_message FROM table_process WHERE "
          + "<choose><when test='tableIds != null and !tableIds.isEmpty()'>"
          + "table_id IN "
          + "<foreach collection='tableIds' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
          + "</when><otherwise>1 = 0</otherwise></choose>"
          + " AND status IN ('PENDING', 'SUBMITTED', 'RUNNING', 'CANCELING', 'UNKNOWN')"
          + " AND (table_id &gt; #{afterTableId}"
          + " OR (table_id = #{afterTableId} AND process_id &gt; #{afterProcessId}))"
          + " ORDER BY table_id ASC, process_id ASC "
          + PAGE_LIMIT
          + "</script>")
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> selectNonTerminalProcesses(
      @Param("tableIds") Collection<Long> tableIds,
      @Param("afterTableId") long afterTableId,
      @Param("afterProcessId") long afterProcessId,
      @Param("limit") int limit);

  @Select(
      "SELECT process_id, table_id, external_process_identifier, status, process_type, process_stage, execution_engine, retry_number, "
          + "create_time, finish_time, fail_message, process_parameters, summary, state_version, action_class "
          + "FROM table_process WHERE table_id in (#{tableIds::number[]}) "
          + "AND status in ('SUBMITTED', 'RUNNING')")
  @Lang(InListExtendedLanguageDriver.class)
  @ResultMap("tableProcessMap")
  List<TableProcessMeta> selectActiveProcesses(@Param("tableIds") Collection<Long> tableIds);
}
