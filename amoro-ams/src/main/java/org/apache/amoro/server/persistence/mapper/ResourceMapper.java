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

import org.apache.amoro.resource.Resource;
import org.apache.amoro.resource.ResourceGroup;
import org.apache.amoro.server.persistence.converter.Long2TsConverter;
import org.apache.amoro.server.persistence.converter.Map2StringConverter;
import org.apache.amoro.server.resource.OptimizerInstance;
import org.apache.amoro.server.resource.ResourceStatus;
import org.apache.amoro.server.resource.TwoPhaseResourceManager.ManagedResource;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Result;
import org.apache.ibatis.annotations.ResultMap;
import org.apache.ibatis.annotations.Results;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public interface ResourceMapper {

  @Select("SELECT group_name, properties, container_name FROM resource_group")
  @Results({
    @Result(property = "name", column = "group_name"),
    @Result(
        property = "properties",
        column = "properties",
        typeHandler = Map2StringConverter.class),
    @Result(property = "container", column = "container_name")
  })
  List<ResourceGroup> selectResourceGroups();

  @Select(
      "SELECT group_name, properties, container_name FROM resource_group WHERE group_name = #{resourceGroup}")
  @Results({
    @Result(property = "name", column = "group_name"),
    @Result(
        property = "properties",
        column = "properties",
        typeHandler = Map2StringConverter.class),
    @Result(property = "container", column = "container_name")
  })
  ResourceGroup selectResourceGroup(@Param("resourceGroup") String groupName);

  @Select(
      "SELECT resource_id, group_name, container_name, thread_count, total_memory, properties"
          + " FROM resource WHERE group_name = #{resourceGroup}")
  @Results({
    @Result(property = "resourceId", column = "resource_id"),
    @Result(property = "groupName", column = "group_name"),
    @Result(property = "containerName", column = "container_name"),
    @Result(property = "threadCount", column = "thread_count"),
    @Result(property = "memoryMb", column = "total_memory"),
    @Result(property = "properties", column = "properties", typeHandler = Map2StringConverter.class)
  })
  List<Resource> selectResourcesByGroup(@Param("resourceGroup") String groupName);

  @Update(
      "UPDATE resource_group SET container_name = #{resourceGroup.container},"
          + " properties = #{resourceGroup.properties,"
          + " typeHandler=org.apache.amoro.server.persistence.converter.JsonObjectConverter}"
          + " WHERE group_name = #{resourceGroup.name}")
  void updateResourceGroup(@Param("resourceGroup") ResourceGroup resourceGroup);

  @Insert(
      "INSERT INTO resource_group (group_name, container_name, properties)"
          + " VALUES (#{resourceGroup.name}, #{resourceGroup.container},"
          + " #{resourceGroup.properties, typeHandler=org.apache.amoro.server.persistence.converter.JsonObjectConverter})")
  void insertResourceGroup(@Param("resourceGroup") ResourceGroup resourceGroup);

  @Delete("DELETE FROM resource_group WHERE group_name = #{name}")
  void deleteResourceGroup(@Param("name") String groupName);

  @Insert(
      "INSERT INTO resource (resource_id, group_name, container_name, thread_count, total_memory, properties)"
          + " VALUES (#{resource.resourceId}, #{resource.groupName}, #{resource.containerName},"
          + " #{resource.threadCount}, #{resource.memoryMb},"
          + " #{resource.properties, typeHandler=org.apache.amoro.server.persistence.converter.JsonObjectConverter})")
  void insertResource(@Param("resource") Resource resource);

  String LIFECYCLE_COLUMNS =
      "resource_id, group_name, container_name, thread_count, total_memory, properties, "
          + "resource_status, provision_deadline_ts";
  String RESOURCE_VALUES =
      "#{resource.resourceId}, #{resource.groupName}, #{resource.containerName}, "
          + "#{resource.threadCount}, #{resource.memoryMb}, "
          + "#{resource.properties, typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}";

  @Insert(
      "INSERT INTO resource ("
          + LIFECYCLE_COLUMNS
          + ") VALUES ("
          + RESOURCE_VALUES
          + ", 'PROVISIONING', #{deadline})")
  void insertProvisioningResource(
      @Param("resource") Resource resource, @Param("deadline") long deadline);

  @Update(
      "UPDATE resource SET resource_status = #{next} WHERE resource_id = #{id} "
          + "AND resource_status = #{expected}")
  int updateResourceStatus(
      @Param("id") String resourceId,
      @Param("expected") ResourceStatus expected,
      @Param("next") ResourceStatus next);

  @Update(
      "UPDATE resource SET resource_status = 'AUTHENTICATED', provision_deadline_ts = NULL "
          + "WHERE resource_id = #{id} AND resource_status = 'PROVISIONING'")
  void authenticateProvisioningResource(@Param("id") String resourceId);

  @Update(
      "UPDATE resource SET properties = #{resource.properties,"
          + " typeHandler=org.apache.amoro.server.persistence.converter.Map2StringConverter}, "
          + "thread_count = #{resource.threadCount}, total_memory = #{resource.memoryMb} "
          + "WHERE resource_id = #{resource.resourceId}")
  void updateProvisionedResource(@Param("resource") Resource resource);

  @Select("SELECT " + LIFECYCLE_COLUMNS + " FROM resource WHERE resource_id = #{id} FOR UPDATE")
  @Results(
      id = "managedResource",
      value = {
        @Result(property = "resourceId", column = "resource_id"),
        @Result(property = "groupName", column = "group_name"),
        @Result(property = "containerName", column = "container_name"),
        @Result(property = "threadCount", column = "thread_count"),
        @Result(property = "memoryMb", column = "total_memory"),
        @Result(
            property = "properties",
            column = "properties",
            typeHandler = ManagedResourcePropertiesConverter.class),
        @Result(property = "resourceStatus", column = "resource_status"),
        @Result(property = "provisionDeadlineTs", column = "provision_deadline_ts")
      })
  ManagedResource lockManagedResource(@Param("id") String resourceId);

  @Select(
      "SELECT "
          + LIFECYCLE_COLUMNS
          + " FROM resource WHERE group_name = #{group} AND resource_status = 'PROVISIONING'")
  @ResultMap("managedResource")
  List<ManagedResource> selectProvisioningResources(@Param("group") String groupName);

  @Select(
      "SELECT "
          + LIFECYCLE_COLUMNS
          + " FROM resource WHERE resource_status = 'PROVISIONING' AND provision_deadline_ts <= #{now}")
  @ResultMap("managedResource")
  List<ManagedResource> selectExpiredProvisioningResources(@Param("now") long now);

  @Select("SELECT " + LIFECYCLE_COLUMNS + " FROM resource WHERE resource_status = 'DRAINING'")
  @ResultMap("managedResource")
  List<ManagedResource> selectDrainingResources();

  @Select(
      "SELECT COALESCE(SUM(thread_count), 0) FROM ("
          + "SELECT o.thread_count FROM optimizer o WHERE o.group_name = #{group} "
          + "AND NOT EXISTS (SELECT 1 FROM resource r WHERE r.resource_id = o.resource_id "
          + "AND r.resource_status IN ('DRAINING', 'RELEASED')) "
          + "UNION ALL SELECT thread_count FROM resource WHERE group_name = #{group} "
          + "AND resource_status = 'PROVISIONING' AND provision_deadline_ts > #{now}"
          + ") active_resources")
  int countEffectiveResourceThreads(@Param("group") String groupName, @Param("now") long now);

  @Delete("DELETE FROM resource WHERE resource_id = #{resourceId}")
  void deleteResource(@Param("resourceId") String resourceId);

  @Select("SELECT * FROM resource WHERE resource_id = #{resourceId}")
  @Results({
    @Result(property = "resourceId", column = "resource_id"),
    @Result(property = "containerName", column = "container_name"),
    @Result(property = "groupName", column = "group_name"),
    @Result(property = "startTime", column = "start_time", typeHandler = Long2TsConverter.class),
    @Result(property = "threadCount", column = "thread_count"),
    @Result(property = "memoryMb", column = "total_memory"),
    @Result(
        property = "properties",
        column = "properties",
        typeHandler = Map2StringConverter.class),
  })
  OptimizerInstance selectResource(@Param("resourceId") String resourceId);

  /** Loads a mutable property map into Resource for legacy rows with NULL or empty properties. */
  final class ManagedResourcePropertiesConverter extends Map2StringConverter {
    @Override
    public Map<String, String> getResult(ResultSet rs, String columnName) throws SQLException {
      Map<String, String> properties = super.getResult(rs, columnName);
      return properties == null ? new HashMap<>() : properties;
    }
  }
}
