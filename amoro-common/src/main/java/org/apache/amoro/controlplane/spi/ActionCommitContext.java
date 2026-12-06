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

import org.apache.amoro.AmoroTable;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable parameter object supplied to {@link
 * FormatLifecyclePlugin#createCommitter(ActionCommitContext)} when creating a centralized {@link
 * TableOptimizingCommitter} protected by {@link CommitReceipt} fencing.
 */
public final class ActionCommitContext {

  private final AmoroTable<?> table;
  private final ActionDescriptor descriptor;
  private final long processId;
  private final long shardEpoch;
  private final String commitToken;
  private final long targetVersionId;
  private final long targetChangeVersionId;
  private final List<StagedTaskDescriptor<?, ?, ?>> successTasks;
  private final Map<String, Long> fromSequence;
  private final Map<String, Long> toSequence;
  private final Map<String, String> properties;

  private ActionCommitContext(Builder builder) {
    this.table = Objects.requireNonNull(builder.table, "table must not be null");
    this.descriptor = Objects.requireNonNull(builder.descriptor, "descriptor must not be null");
    Preconditions.checkArgument(
        builder.processId >= 0L, "processId must be >= 0, got %s", builder.processId);
    Preconditions.checkArgument(
        builder.shardEpoch >= 0L, "shardEpoch must be >= 0, got %s", builder.shardEpoch);
    this.processId = builder.processId;
    this.shardEpoch = builder.shardEpoch;
    this.commitToken =
        builder.commitToken != null
            ? builder.commitToken
            : (builder.processId > 0L ? CommitReceipt.defaultCommitToken(builder.processId) : "");
    this.targetVersionId = builder.targetVersionId;
    this.targetChangeVersionId = builder.targetChangeVersionId;
    this.successTasks =
        builder.successTasks.isEmpty()
            ? Collections.emptyList()
            : Collections.unmodifiableList(new ArrayList<>(builder.successTasks));
    this.fromSequence =
        builder.fromSequence.isEmpty()
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new LinkedHashMap<>(builder.fromSequence));
    this.toSequence =
        builder.toSequence.isEmpty()
            ? Collections.emptyMap()
            : Collections.unmodifiableMap(new LinkedHashMap<>(builder.toSequence));
    this.properties = SpiContextSupport.immutableProperties(builder.properties);
  }

  /** Creates a new builder for {@link ActionCommitContext}. */
  public static Builder builder(AmoroTable<?> table, ActionDescriptor descriptor) {
    return new Builder(table, descriptor);
  }

  public AmoroTable<?> getTable() {
    return table;
  }

  public ActionDescriptor getDescriptor() {
    return descriptor;
  }

  public long getProcessId() {
    return processId;
  }

  public long getShardEpoch() {
    return shardEpoch;
  }

  public String getCommitToken() {
    return commitToken;
  }

  public long getTargetVersionId() {
    return targetVersionId;
  }

  public long getTargetChangeVersionId() {
    return targetChangeVersionId;
  }

  public List<StagedTaskDescriptor<?, ?, ?>> getSuccessTasks() {
    return successTasks;
  }

  public Map<String, Long> getFromSequence() {
    return fromSequence;
  }

  public Map<String, Long> getToSequence() {
    return toSequence;
  }

  public Map<String, String> getProperties() {
    return properties;
  }

  /** Builder for {@link ActionCommitContext}. */
  public static final class Builder {
    private final AmoroTable<?> table;
    private final ActionDescriptor descriptor;
    private long processId = 0L;
    private long shardEpoch = 0L;
    @Nullable private String commitToken;
    private long targetVersionId = TableActionEvaluation.NO_VERSION_ID;
    private long targetChangeVersionId = TableActionEvaluation.NO_VERSION_ID;
    private final List<StagedTaskDescriptor<?, ?, ?>> successTasks = new ArrayList<>();
    private final Map<String, Long> fromSequence = new LinkedHashMap<>();
    private final Map<String, Long> toSequence = new LinkedHashMap<>();
    private final Map<String, String> properties = new LinkedHashMap<>();

    private Builder(AmoroTable<?> table, ActionDescriptor descriptor) {
      this.table = table;
      this.descriptor = descriptor;
    }

    public Builder processId(long processId) {
      this.processId = processId;
      return this;
    }

    public Builder shardEpoch(long shardEpoch) {
      this.shardEpoch = shardEpoch;
      return this;
    }

    public Builder commitToken(@Nullable String commitToken) {
      this.commitToken = commitToken;
      return this;
    }

    public Builder targetVersionId(long targetVersionId) {
      this.targetVersionId = targetVersionId;
      return this;
    }

    public Builder targetChangeVersionId(long targetChangeVersionId) {
      this.targetChangeVersionId = targetChangeVersionId;
      return this;
    }

    public Builder successTasks(
        @Nullable Collection<? extends StagedTaskDescriptor<?, ?, ?>> successTasks) {
      this.successTasks.clear();
      if (successTasks != null) {
        for (StagedTaskDescriptor<?, ?, ?> task : successTasks) {
          this.successTasks.add(Objects.requireNonNull(task, "successTask must not be null"));
        }
      }
      return this;
    }

    public Builder fromSequence(@Nullable Map<String, Long> fromSequence) {
      copySequence(fromSequence, this.fromSequence);
      return this;
    }

    public Builder toSequence(@Nullable Map<String, Long> toSequence) {
      copySequence(toSequence, this.toSequence);
      return this;
    }

    public Builder properties(@Nullable Map<String, String> properties) {
      SpiContextSupport.copyProperties(properties, this.properties);
      return this;
    }

    private static void copySequence(@Nullable Map<String, Long> source, Map<String, Long> target) {
      target.clear();
      if (source != null) {
        source.forEach(
            (k, v) ->
                target.put(
                    Objects.requireNonNull(k, "sequence key must not be null"),
                    Objects.requireNonNull(v, "sequence value must not be null")));
      }
    }

    public ActionCommitContext build() {
      return new ActionCommitContext(this);
    }
  }
}
