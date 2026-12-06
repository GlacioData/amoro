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

import org.apache.amoro.server.persistence.converter.Long2TsConverter;
import org.apache.amoro.server.persistence.converter.Map2StringConverter;
import org.apache.amoro.server.resource.OptimizerInstance;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.sql.Timestamp;
import java.util.List;
import java.util.Map;

/** optimize mapper. */
@Mapper
public interface OptimizerMapper {

  @Insert(
      "INSERT INTO optimizer (token, resource_id, group_name,container_name, start_time, touch_time, "
          + "thread_count, total_memory, properties) VALUES (#{optimizer.token}, #{optimizer.resourceId, jdbcType=VARCHAR},"
          + " #{optimizer.groupName}, #{optimizer.containerName},"
          + " #{optimizer.startTime, typeHandler=org.apache.amoro.server.persistence.converter.Long2TsConverter},"
          + " #{optimizer.touchTime, typeHandler=org.apache.amoro.server.persistence.converter.Long2TsConverter},"
          + " #{optimizer.threadCount}, #{optimizer.memoryMb},"
          + " #{optimizer.properties, typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter})")
  void insertOptimizer(@Param("optimizer") OptimizerInstance optimizer);

  @Update("UPDATE optimizer SET touch_time = CURRENT_TIMESTAMP WHERE token = #{token}")
  void updateTouchTime(@Param("token") String token);

  @Update(
      "<script><bind name='timeType' value='_databaseId == &quot;mysql&quot; ? &quot;DATETIME(3)&quot; : &quot;TIMESTAMP&quot;'/>"
          + "UPDATE optimizer SET touch_time = CASE "
          + "<foreach collection='touches' index='token' item='time'>"
          + "WHEN token = #{token} AND touch_time &lt; #{time,"
          + "typeHandler=org.apache.amoro.server.persistence.converter.Long2TsConverter} "
          + "THEN CAST(#{time,typeHandler=org.apache.amoro.server.persistence.converter.Long2TsConverter} AS ${timeType}) "
          + "</foreach>"
          + "ELSE touch_time END WHERE token IN "
          + "<foreach collection='touches' index='token' item='time' open='(' separator=',' close=')'>"
          + "#{token}</foreach></script>")
  int updateTouchTimes(@Param("touches") Map<String, Long> touches);

  @Delete("DELETE FROM optimizer WHERE token = #{token} AND touch_time <= #{cutoff}")
  int deleteIfExpired(@Param("token") String token, @Param("cutoff") Timestamp cutoff);

  @Select("SELECT touch_time FROM optimizer WHERE token = #{token}")
  Timestamp selectTouchTime(@Param("token") String token);

  @Delete("DELETE FROM optimizer WHERE token = #{token}")
  void deleteOptimizer(@Param("token") String token);

  @Select(
      "SELECT token, resource_id, group_name, container_name, start_time, touch_time,"
          + "thread_count, total_memory, properties FROM optimizer o WHERE NOT EXISTS "
          + "(SELECT 1 FROM resource r WHERE r.resource_id = o.resource_id "
          + "AND r.resource_status IN ('DRAINING', 'RELEASED'))")
  @Results({
    @Result(property = "token", column = "token"),
    @Result(property = "resourceId", column = "resource_id"),
    @Result(property = "groupName", column = "group_name"),
    @Result(property = "containerName", column = "container_name"),
    @Result(property = "startTime", column = "start_time", typeHandler = Long2TsConverter.class),
    @Result(property = "touchTime", column = "touch_time", typeHandler = Long2TsConverter.class),
    @Result(property = "threadCount", column = "thread_count"),
    @Result(property = "memoryMb", column = "total_memory"),
    @Result(
        property = "properties",
        column = "properties",
        typeHandler = Map2StringConverter.class),
  })
  List<OptimizerInstance> selectAll();

  @Select(
      "SELECT token, resource_id, group_name, container_name, start_time, touch_time,"
          + "thread_count, total_memory, properties FROM optimizer WHERE resource_id = #{resourceId}")
  @Results({
    @Result(property = "token", column = "token"),
    @Result(property = "resourceId", column = "resource_id"),
    @Result(property = "groupName", column = "group_name"),
    @Result(property = "containerName", column = "container_name"),
    @Result(property = "startTime", column = "start_time", typeHandler = Long2TsConverter.class),
    @Result(property = "touchTime", column = "touch_time", typeHandler = Long2TsConverter.class),
    @Result(property = "threadCount", column = "thread_count"),
    @Result(property = "memoryMb", column = "total_memory"),
    @Result(
        property = "properties",
        column = "properties",
        typeHandler = Map2StringConverter.class),
  })
  List<OptimizerInstance> selectByResourceId(@Param("resourceId") String resourceId);
}
