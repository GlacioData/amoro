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

import org.apache.amoro.shade.guava32.com.google.common.collect.Maps;
import org.apache.amoro.table.TableSummary;

import java.util.HashMap;
import java.util.Map;

/** The class for table used when transfer data from/to database. */
public class TableRuntimeMeta {
  private Long tableId;
  private volatile String groupName;
  private volatile Integer statusCode;
  private volatile long statusCodeUpdateTime = System.currentTimeMillis();
  private volatile Map<String, String> tableConfig = new HashMap<>();
  private volatile TableSummary tableSummary = new TableSummary();
  private String bucketId;
  private volatile long stateVersion;
  private long shardEpoch;

  public TableRuntimeMeta copy() {
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(this.tableId);
    meta.setGroupName(this.groupName);
    meta.setStatusCodeWithUpdateTime(this.statusCode, this.statusCodeUpdateTime);
    meta.setTableConfig(Maps.newHashMap(this.tableConfig));
    meta.setTableSummary(this.tableSummary.copy());
    meta.setBucketId(this.bucketId);
    meta.setStateVersion(this.stateVersion);
    meta.setShardEpoch(this.shardEpoch);
    return meta;
  }

  public long getStateVersion() {
    return stateVersion;
  }

  public void setStateVersion(long stateVersion) {
    this.stateVersion = stateVersion;
  }

  public long getShardEpoch() {
    return shardEpoch;
  }

  public void setShardEpoch(long shardEpoch) {
    this.shardEpoch = shardEpoch;
  }

  public Long getTableId() {
    return tableId;
  }

  public String getGroupName() {
    return groupName;
  }

  public Integer getStatusCode() {
    return statusCode;
  }

  public long getStatusCodeUpdateTime() {
    return statusCodeUpdateTime;
  }

  public Map<String, String> getTableConfig() {
    return tableConfig;
  }

  public TableSummary getTableSummary() {
    return tableSummary == null ? new TableSummary() : tableSummary;
  }

  public String getBucketId() {
    return bucketId;
  }

  public void setTableId(Long tableId) {
    this.tableId = tableId;
  }

  public void setGroupName(String groupName) {
    this.groupName = groupName;
  }

  public void setStatusCode(Integer statusCode) {
    setStatusCodeWithUpdateTime(statusCode, System.currentTimeMillis());
  }

  /** Copies a status together with its persisted transition time. */
  public void setStatusCodeWithUpdateTime(Integer statusCode, long statusCodeUpdateTime) {
    this.statusCode = statusCode;
    this.statusCodeUpdateTime = statusCodeUpdateTime;
  }

  public void setStatusCodeUpdateTime(long statusCodeUpdateTime) {
    this.statusCodeUpdateTime = statusCodeUpdateTime;
  }

  public void setTableConfig(Map<String, String> tableConfig) {
    this.tableConfig = tableConfig;
  }

  public void setTableSummary(TableSummary tableSummary) {
    this.tableSummary = tableSummary;
  }

  public void setBucketId(String bucketId) {
    this.bucketId = bucketId;
  }
}
