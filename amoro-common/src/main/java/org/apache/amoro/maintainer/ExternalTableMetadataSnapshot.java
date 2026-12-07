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

package org.apache.amoro.maintainer;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Format-neutral snapshot of an external table's synchronized metadata for persistence in AMS
 * without requiring format modules to depend on AMS server internals.
 */
public final class ExternalTableMetadataSnapshot {

  private final ServerTableIdentifier tableIdentifier;
  private final String tableLocation;
  private final String baseLocation;
  private final String changeLocation;
  private final String primaryKey;
  private final Map<String, String> properties;
  private final String schemaJson;
  private final String bucketMode;
  private final Integer numBuckets;
  private final String snapshotId;
  private final String tableComment;

  private ExternalTableMetadataSnapshot(Builder builder) {
    this.tableIdentifier =
        Preconditions.checkNotNull(builder.tableIdentifier, "tableIdentifier must not be null");
    this.tableLocation = builder.tableLocation;
    this.baseLocation = builder.baseLocation;
    this.changeLocation = builder.changeLocation;
    this.primaryKey = builder.primaryKey;
    this.properties =
        builder.properties == null
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new LinkedHashMap<>(builder.properties));
    this.schemaJson = builder.schemaJson;
    this.bucketMode = builder.bucketMode;
    this.numBuckets = builder.numBuckets;
    this.snapshotId = builder.snapshotId;
    this.tableComment = builder.tableComment;
  }

  public static Builder builder(ServerTableIdentifier tableIdentifier) {
    return new Builder(tableIdentifier);
  }

  public ServerTableIdentifier getTableIdentifier() {
    return tableIdentifier;
  }

  public String getTableLocation() {
    return tableLocation;
  }

  public String getBaseLocation() {
    return baseLocation;
  }

  public String getChangeLocation() {
    return changeLocation;
  }

  public String getPrimaryKey() {
    return primaryKey;
  }

  public Map<String, String> getProperties() {
    return properties;
  }

  public String getSchemaJson() {
    return schemaJson;
  }

  public String getBucketMode() {
    return bucketMode;
  }

  public Integer getNumBuckets() {
    return numBuckets;
  }

  public String getSnapshotId() {
    return snapshotId;
  }

  public String getTableComment() {
    return tableComment;
  }

  /** Builder for {@link ExternalTableMetadataSnapshot}. */
  public static final class Builder {
    private final ServerTableIdentifier tableIdentifier;
    private String tableLocation;
    private String baseLocation;
    private String changeLocation;
    private String primaryKey;
    private Map<String, String> properties;
    private String schemaJson;
    private String bucketMode;
    private Integer numBuckets;
    private String snapshotId;
    private String tableComment;

    private Builder(ServerTableIdentifier tableIdentifier) {
      this.tableIdentifier = tableIdentifier;
    }

    public Builder tableLocation(String tableLocation) {
      this.tableLocation = tableLocation;
      return this;
    }

    public Builder baseLocation(String baseLocation) {
      this.baseLocation = baseLocation;
      return this;
    }

    public Builder changeLocation(String changeLocation) {
      this.changeLocation = changeLocation;
      return this;
    }

    public Builder primaryKey(String primaryKey) {
      this.primaryKey = primaryKey;
      return this;
    }

    public Builder properties(Map<String, String> properties) {
      this.properties = properties;
      return this;
    }

    public Builder schemaJson(String schemaJson) {
      this.schemaJson = schemaJson;
      return this;
    }

    public Builder bucketMode(String bucketMode) {
      this.bucketMode = bucketMode;
      return this;
    }

    public Builder numBuckets(Integer numBuckets) {
      this.numBuckets = numBuckets;
      return this;
    }

    public Builder snapshotId(String snapshotId) {
      this.snapshotId = snapshotId;
      return this;
    }

    public Builder tableComment(String tableComment) {
      this.tableComment = tableComment;
      return this;
    }

    public ExternalTableMetadataSnapshot build() {
      return new ExternalTableMetadataSnapshot(this);
    }
  }
}
