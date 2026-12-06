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

package org.apache.amoro.controlplane.spi;

import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonAlias;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import java.io.Serializable;
import java.util.Objects;

/**
 * Durable version pin held by an active action from {@code PLANNING} entry until completion or
 * terminal cancellation.
 *
 * <p>Tracks both the exact {@code pinnedVersionId} within a {@code versionDomain} (supporting
 * non-monotonic random 64-bit Iceberg snapshot IDs and dual-domain Mixed tables) and a monotonic
 * {@code retentionOrderMillis} coordinate so concurrent expiration/GC actions never delete pinned
 * snapshots or manifest anchors.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class VersionPin implements Serializable {

  private static final long serialVersionUID = 1L;

  private final long processId;
  private final TableActionClass actionClass;
  private final String versionDomain;
  private final long pinnedVersionId;
  private final long retentionOrderMillis;
  private final long pinnedAt;

  private VersionPin(
      long processId,
      TableActionClass actionClass,
      String versionDomain,
      long pinnedVersionId,
      long retentionOrderMillis,
      long pinnedAt) {
    Preconditions.checkArgument(processId > 0L, "processId must be > 0, got %s", processId);
    this.actionClass = Objects.requireNonNull(actionClass, "actionClass must not be null");
    Preconditions.checkArgument(
        versionDomain != null && !versionDomain.trim().isEmpty(),
        "versionDomain must not be blank");
    Preconditions.checkArgument(
        pinnedVersionId >= 0L, "pinnedVersionId must be >= 0, got %s", pinnedVersionId);
    Preconditions.checkArgument(
        retentionOrderMillis >= 0L,
        "retentionOrderMillis must be >= 0, got %s",
        retentionOrderMillis);
    Preconditions.checkArgument(pinnedAt >= 0L, "pinnedAt must be >= 0, got %s", pinnedAt);
    this.processId = processId;
    this.versionDomain = versionDomain.trim();
    this.pinnedVersionId = pinnedVersionId;
    this.retentionOrderMillis = retentionOrderMillis;
    this.pinnedAt = pinnedAt;
  }

  /**
   * Strict JSON creator rejecting missing fields, explicit {@code null}s, blank domains, and
   * non-string enum encodings (e.g. numeric ordinals).
   */
  @JsonCreator
  public static VersionPin fromJson(
      @JsonProperty(value = "processId", required = true) JsonNode processIdNode,
      @JsonProperty(value = "actionClass", required = true) JsonNode actionClassNode,
      @JsonProperty(value = "versionDomain", required = true) JsonNode versionDomainNode,
      @JsonProperty(value = "pinnedVersionId", required = true) JsonNode pinnedVersionIdNode,
      @JsonProperty(value = "retentionOrderMillis", required = true)
          JsonNode retentionOrderMillisNode,
      @JsonProperty("pinnedAt") @JsonAlias("pinnedAtMillis") JsonNode pinnedAtNode) {
    long parsedProcessId = parseRequiredLong(processIdNode, "processId");
    TableActionClass parsedActionClass = parseEnumText(actionClassNode, TableActionClass.class);
    String parsedDomain = parseRequiredText(versionDomainNode, "versionDomain");
    long parsedPinnedVersionId = parseRequiredLong(pinnedVersionIdNode, "pinnedVersionId");
    long parsedRetentionOrderMillis =
        parseRequiredLong(retentionOrderMillisNode, "retentionOrderMillis");
    long parsedPinnedAt = parseRequiredLong(pinnedAtNode, "pinnedAt");
    return new VersionPin(
        parsedProcessId,
        parsedActionClass,
        parsedDomain,
        parsedPinnedVersionId,
        parsedRetentionOrderMillis,
        parsedPinnedAt);
  }

  /** Creates a validated {@link VersionPin} in {@link TableVersionStamp#DEFAULT_DOMAIN}. */
  public static VersionPin of(
      long processId,
      TableActionClass actionClass,
      long pinnedVersionId,
      long retentionOrderMillis,
      long pinnedAt) {
    return of(
        processId,
        actionClass,
        TableVersionStamp.DEFAULT_DOMAIN,
        pinnedVersionId,
        retentionOrderMillis,
        pinnedAt);
  }

  /** Creates a validated {@link VersionPin} for an explicit version domain. */
  public static VersionPin of(
      long processId,
      TableActionClass actionClass,
      String versionDomain,
      long pinnedVersionId,
      long retentionOrderMillis,
      long pinnedAt) {
    return new VersionPin(
        processId, actionClass, versionDomain, pinnedVersionId, retentionOrderMillis, pinnedAt);
  }

  static long parseRequiredLong(JsonNode node, String fieldName) {
    Objects.requireNonNull(node, fieldName + " must not be null");
    if (!node.isIntegralNumber() || !node.canConvertToLong()) {
      throw new IllegalArgumentException(fieldName + " must be an integral number, got " + node);
    }
    return node.longValue();
  }

  static int parseRequiredInt(JsonNode node, String fieldName) {
    Objects.requireNonNull(node, fieldName + " must not be null");
    if (!node.isIntegralNumber() || !node.canConvertToInt()) {
      throw new IllegalArgumentException(fieldName + " must be a 32-bit integer, got " + node);
    }
    return node.intValue();
  }

  static <E extends Enum<E>> E parseEnumText(JsonNode node, Class<E> enumType) {
    Objects.requireNonNull(node, enumType.getSimpleName() + " must not be null");
    if (!node.isTextual()) {
      throw new IllegalArgumentException(
          enumType.getSimpleName() + " must be an exact enum string, got " + node);
    }
    return Enum.valueOf(enumType, node.asText());
  }

  static String parseRequiredText(JsonNode node, String fieldName) {
    Objects.requireNonNull(node, fieldName + " must not be null");
    if (!node.isTextual()) {
      throw new IllegalArgumentException(fieldName + " must be a JSON string, got " + node);
    }
    String text = node.asText();
    Preconditions.checkArgument(!text.trim().isEmpty(), "%s must not be blank", fieldName);
    return text;
  }

  @JsonProperty("processId")
  public long getProcessId() {
    return processId;
  }

  @JsonProperty("actionClass")
  public TableActionClass getActionClass() {
    return actionClass;
  }

  @JsonProperty("versionDomain")
  public String getVersionDomain() {
    return versionDomain;
  }

  @JsonProperty("pinnedVersionId")
  public long getPinnedVersionId() {
    return pinnedVersionId;
  }

  @JsonProperty("retentionOrderMillis")
  public long getRetentionOrderMillis() {
    return retentionOrderMillis;
  }

  @JsonProperty("pinnedAt")
  public long getPinnedAt() {
    return pinnedAt;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof VersionPin)) {
      return false;
    }
    VersionPin that = (VersionPin) o;
    return processId == that.processId
        && pinnedVersionId == that.pinnedVersionId
        && retentionOrderMillis == that.retentionOrderMillis
        && pinnedAt == that.pinnedAt
        && actionClass == that.actionClass
        && versionDomain.equals(that.versionDomain);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        processId, actionClass, versionDomain, pinnedVersionId, retentionOrderMillis, pinnedAt);
  }

  @Override
  public String toString() {
    return "VersionPin{"
        + "processId="
        + processId
        + ", actionClass="
        + actionClass
        + ", versionDomain='"
        + versionDomain
        + '\''
        + ", pinnedVersionId="
        + pinnedVersionId
        + ", retentionOrderMillis="
        + retentionOrderMillis
        + ", pinnedAt="
        + pinnedAt
        + '}';
  }
}
