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

import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.controlplane.commit.FencedTableTransaction;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.reconcile.LifecycleCheckpoint;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.persistence.BucketShardEpochMeta;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.BucketShardEpochMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.utils.JacksonUtil;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;
import org.apache.ibatis.session.Configuration;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;

/** Publishes bucket ownership and fences the previous owner's table runtimes in one transaction. */
public final class EpochShardCoordinator extends PersistentBase {
  public static final int PAGE_SIZE = 1024;
  public static final String LOCAL_WORKER_KEY = "local_worker_binding";
  public static final String LOCAL_EXIT_KEY = "local_exit_receipt";
  private final FencedTableTransaction transactions = new FencedTableTransaction();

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

  private static Configuration ensureMapper() {
    Configuration configuration = SqlSessionFactoryProvider.getInstance().get().getConfiguration();
    synchronized (configuration) {
      if (!configuration.hasMapper(ShardRuntimeEpochMapper.class)) {
        configuration.addMapper(ShardRuntimeEpochMapper.class);
      }
    }
    return configuration;
  }

  private void advanceTableEpochs(String bucketId, long epoch) {
    String dialect = ensureMapper().getDatabaseId();
    if ("mysql".equals(dialect) || "postgres".equals(dialect)) {
      // Acquire locks in primary-key order before the bulk UPDATE. Restrict it to exactly the
      // locked page so even a concurrently inserted runtime cannot change the lock order.
      doAs(
          ShardRuntimeEpochMapper.class,
          mapper -> {
            long cursor = 0L;
            while (true) {
              List<Long> ids = mapper.lockPage(bucketId, cursor, PAGE_SIZE);
              if (ids.isEmpty()) {
                return;
              }
              mapper.advancePage(ids, epoch);
              if (ids.size() < PAGE_SIZE) {
                return;
              }
              cursor = ids.get(ids.size() - 1);
            }
          });
      return;
    }
    // Derby releases FOR UPDATE cursor locks under READ COMMITTED. Update the ordered IDs
    // individually and recheck monotonicity in case a concurrent loader aligned the runtime.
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
      List<TableRuntimeMeta> ordered = page;
      doAs(
          ShardRuntimeEpochMapper.class,
          mapper ->
              ordered.forEach(
                  runtime ->
                      mapper.advanceShardEpochMonotonic(bucketId, runtime.getTableId(), epoch)));
      cursor = page.get(page.size() - 1).getTableId();
    } while (page.size() == PAGE_SIZE);
  }

  interface ShardRuntimeEpochMapper {
    @Select(
        "SELECT table_id FROM table_runtime WHERE bucket_id = #{bucketId} "
            + "AND table_id > #{afterId} ORDER BY table_id ASC LIMIT #{limit} FOR UPDATE")
    List<Long> lockPage(
        @Param("bucketId") String bucketId,
        @Param("afterId") long afterId,
        @Param("limit") int limit);

    @Update(
        "<script>UPDATE table_runtime SET shard_epoch = #{epoch}, state_version = state_version + 1 "
            + "WHERE shard_epoch &lt; #{epoch} AND table_id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach></script>")
    void advancePage(@Param("ids") List<Long> ids, @Param("epoch") long epoch);

    @Update(
        "UPDATE "
            + TableRuntimeMapper.TABLE_NAME
            + " SET shard_epoch = #{epoch}, state_version = state_version + 1 "
            + "WHERE bucket_id = #{bucketId} AND table_id = #{tableId} "
            + "AND shard_epoch < #{epoch}")
    void advanceShardEpochMonotonic(
        @Param("bucketId") String bucketId,
        @Param("tableId") long tableId,
        @Param("epoch") long epoch);

    @Update(
        "UPDATE table_runtime_state SET state_version = 1 "
            + "WHERE state_id = #{stateId} AND table_id = #{tableId} "
            + "AND state_key = '"
            + LOCAL_WORKER_KEY
            + "' AND state_version = 0")
    int claimExit(@Param("stateId") long stateId, @Param("tableId") long tableId);

    @Select(
        "<script>SELECT s.state_id FROM table_runtime_state s INNER JOIN table_runtime r "
            + "ON r.table_id = s.table_id WHERE s.state_key = '"
            + LOCAL_WORKER_KEY
            + "' "
            + "AND s.state_version = 0 AND r.bucket_id IN "
            + "<foreach collection='buckets' item='bucket' open='(' separator=',' close=')'>"
            + "#{bucket}</foreach> "
            + "<choose><when test=\"_databaseId == 'derby'\">FETCH FIRST 1 ROW ONLY</when>"
            + "<otherwise>LIMIT 1</otherwise></choose></script>")
    Long pendingWorker(@Param("buckets") Set<String> buckets);

    @Delete(
        "DELETE FROM table_runtime_state WHERE table_id = #{tableId} AND state_key = '"
            + LOCAL_EXIT_KEY
            + "'")
    int deleteLocalExitReceipt(@Param("tableId") long tableId);
  }

  /** Each poll owns a short read session. The caller waits only after it has closed. */
  public boolean hasPendingWorkers(Set<String> buckets) {
    if (buckets.isEmpty()) {
      return false;
    }
    ensureMapper();
    return getAs(ShardRuntimeEpochMapper.class, mapper -> mapper.pendingWorker(buckets)) != null;
  }

  /**
   * Reserve one delivery slot in the transaction admitting a local process. Version zero binds the
   * identity before storage I/O. Only a real exit can advance that row to version one. The
   * generated state_id prevents a delayed CAS from touching a replacement reservation.
   */
  public LocalExitReceipt bindLocalWorker(
      NestedSqlSession session, long tableId, long processId, long epoch) {
    FencedTableTransaction.requireFence(session, tableId, epoch);
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState state = mapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
    if (state == null) {
      throw new RuntimeStateConflictException(tableId, TableTransitions.STATE_KEY);
    }
    LifecycleCheckpoint checkpoint = LifecycleCheckpoint.decode(state);
    LocalExitReceipt binding =
        new LocalExitReceipt(
            tableId,
            processId,
            epoch,
            checkpoint.getLocalOwnerNodeKey(),
            checkpoint.getLocalOwnerIncarnationId(),
            0L);
    if (!binding.matches(checkpoint)
        || checkpoint.getPhase() != ControlPhase.EXECUTING
        || checkpoint.isLocalGracefulReleased()) {
      throw new RuntimeStateConflictException(tableId, TableTransitions.STATE_KEY);
    }
    TableRuntimeState prior = mapper.getCurrentState(tableId, LOCAL_WORKER_KEY);
    if (prior != null) {
      // A terminal process may have been retired on independent proof of death.
      if (LocalExitReceipt.decode(prior.getStateValue()).processId == processId) {
        throw new RuntimeStateConflictException(tableId, LOCAL_WORKER_KEY);
      }
      mapper.removeState(prior.getStateId());
      // Delete the binding first. A racing old publisher either loses claimExit or has
      // committed its insert by the time this transaction can remove the binding.
      ensureMapper();
      getMapper(session, ShardRuntimeEpochMapper.class).deleteLocalExitReceipt(tableId);
    }
    mapper.saveState(tableId, LOCAL_WORKER_KEY, binding.encode());
    return binding;
  }

  /**
   * Clears a local worker binding matching {@code processId} and any stale exit receipt inside the
   * caller's fenced runtime transaction.
   */
  public static void clearLocalWorkerBinding(
      NestedSqlSession session, long tableId, long processId, long epoch) {
    FencedTableTransaction.requireFence(session, tableId, epoch);
    ensureMapper();
    TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
    TableRuntimeState slot = mapper.getCurrentState(tableId, LOCAL_WORKER_KEY);
    if (slot != null && LocalExitReceipt.decode(slot.getStateValue()).processId == processId) {
      mapper.removeState(slot.getStateId());
    }
    getMapper(session, ShardRuntimeEpochMapper.class).deleteLocalExitReceipt(tableId);
  }

  /**
   * Called by the worker's finally block, including after the drain deadline. If cutover wins the
   * runtime lock, the old owner may only complete its previously reserved delivery slot.
   */
  public boolean recordLocalExit(LocalExitReceipt receipt) {
    if (NestedSqlSession.hasActiveSession() || receipt.exitedAtMillis <= 0) {
      throw new IllegalStateException(
          "Worker exit requires an independent transaction and exit time");
    }
    long id = receipt.tableId;
    try {
      return transactions.execute(
          id,
          receipt.oldEpoch,
          session -> {
            TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
            TableRuntimeState slot = mapper.getCurrentState(id, LOCAL_WORKER_KEY);
            if (slot == null || slot.getStateVersion() != 0 || !receipt.matchesBinding(slot)) {
              return false;
            }
            TableRuntimeState saved = mapper.getCurrentState(id, TableTransitions.STATE_KEY);
            if (saved != null) {
              LifecycleCheckpoint current = LifecycleCheckpoint.decode(saved);
              if (current.getPhase().isBusy()) {
                if (!receipt.matches(current)) {
                  return false;
                }
                LifecycleCheckpoint released =
                    current.withLocalExecution(
                        receipt.ownerNodeKey,
                        receipt.ownerIncarnationId,
                        current.getLocalStartedAtMs(),
                        current.getLocalLeaseObservedExpiryMs(),
                        true);
                if (mapper.setStateValueIfVersion(
                        id, TableTransitions.STATE_KEY, saved.getStateVersion(), released.encode())
                    != 1) {
                  throw new RuntimeStateConflictException(id, TableTransitions.STATE_KEY);
                }
              }
            }
            mapper.removeState(slot.getStateId());
            return true;
          });
    } catch (RuntimeStateConflictException conflict) {
      Long epoch = getAs(TableRuntimeMapper.class, mapper -> mapper.selectShardEpoch(id));
      if (epoch == null) {
        return false;
      }
      if (epoch <= receipt.oldEpoch) {
        throw conflict;
      }
      // No runtime or business-state locks here. Preserve the original epoch independently
      // of the immutable receipt, even if the table moves again before the next recovery.
      ensureMapper();
      return updateAs(
              TableRuntimeMapper.class,
              mapper -> {
                TableRuntimeState slot = mapper.getCurrentState(id, LOCAL_WORKER_KEY);
                if (slot == null || slot.getStateVersion() != 0 || !receipt.matchesBinding(slot)) {
                  return 0;
                }
                if (updateAs(
                        ShardRuntimeEpochMapper.class,
                        claims -> claims.claimExit(slot.getStateId(), id))
                    != 1) {
                  return 0;
                }
                mapper.saveState(id, LOCAL_EXIT_KEY, receipt.encode());
                return 1;
              })
          == 1;
    }
  }

  /**
   * Verify against the durable active process under the new epoch. The executor supplies its normal
   * terminal writes (including pin release) in this same transaction. A rollback retains the
   * receipt. Never query bucket ownership or take a JVM table lock from the callback.
   */
  public boolean consumeLocalExit(
      long tableId,
      long processId,
      long newEpoch,
      BiConsumer<NestedSqlSession, LifecycleCheckpoint> converge) {
    return transactions.execute(
        tableId,
        newEpoch,
        session -> {
          TableRuntimeMapper mapper = getMapper(session, TableRuntimeMapper.class);
          TableRuntimeState slot = mapper.getCurrentState(tableId, LOCAL_WORKER_KEY);
          if (slot == null || slot.getStateVersion() != 1) {
            return false;
          }
          TableRuntimeState exit = mapper.getCurrentState(tableId, LOCAL_EXIT_KEY);
          if (exit == null || exit.getStateVersion() != 0) {
            return false;
          }
          LocalExitReceipt receipt = LocalExitReceipt.decode(exit.getStateValue());
          if (receipt.tableId != tableId
              || receipt.processId != processId
              || receipt.oldEpoch >= newEpoch
              || !receipt.matchesBinding(slot)
              || receipt.exitedAtMillis <= 0) {
            return false;
          }
          TableRuntimeState saved = mapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
          if (saved == null) {
            return false;
          }
          LifecycleCheckpoint current = LifecycleCheckpoint.decode(saved);
          if (!receipt.matches(current)) {
            return false;
          }
          converge.accept(session, current);
          TableRuntimeState after = mapper.getCurrentState(tableId, TableTransitions.STATE_KEY);
          if (after != null && LifecycleCheckpoint.decode(after).getPhase().isBusy()) {
            throw new IllegalStateException(
                "Cannot consume a worker exit while the local slot is active");
          }
          mapper.removeState(slot.getStateId());
          mapper.removeState(exit.getStateId());
          return true;
        });
  }

  /** Immutable attempt identity. A zero exit time denotes an unfulfilled reservation only. */
  public static final class LocalExitReceipt {
    private static final ObjectMapper JSON =
        new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT);

    public final long tableId;
    public final long processId;
    public final long oldEpoch;
    public final String ownerNodeKey;
    public final String ownerIncarnationId;
    public final long exitedAtMillis;

    @JsonCreator
    public LocalExitReceipt(
        @JsonProperty("tableId") long tableId,
        @JsonProperty("processId") long processId,
        @JsonProperty("oldEpoch") long oldEpoch,
        @JsonProperty("ownerNodeKey") String ownerNodeKey,
        @JsonProperty("ownerIncarnationId") String ownerIncarnationId,
        @JsonProperty("exitedAtMillis") long exitedAtMillis) {
      if (tableId <= 0
          || processId <= 0
          || oldEpoch < 0
          || exitedAtMillis < 0
          || ownerNodeKey == null
          || ownerNodeKey.trim().isEmpty()
          || ownerIncarnationId == null
          || ownerIncarnationId.trim().isEmpty()) {
        throw new IllegalArgumentException("Invalid local worker identity or exit time");
      }
      this.tableId = tableId;
      this.processId = processId;
      this.oldEpoch = oldEpoch;
      this.ownerNodeKey = ownerNodeKey;
      this.ownerIncarnationId = ownerIncarnationId;
      this.exitedAtMillis = exitedAtMillis;
    }

    public LocalExitReceipt exitedAt(long time) {
      if (time <= 0 || exitedAtMillis != 0) {
        throw new IllegalArgumentException("Expected an unfulfilled local exit");
      }
      return new LocalExitReceipt(
          tableId, processId, oldEpoch, ownerNodeKey, ownerIncarnationId, time);
    }

    private boolean matchesBinding(TableRuntimeState slot) {
      LocalExitReceipt bound = decode(slot.getStateValue());
      return bound.exitedAtMillis == 0
          && bound.tableId == tableId
          && bound.processId == processId
          && bound.oldEpoch == oldEpoch
          && bound.ownerNodeKey.equals(ownerNodeKey)
          && bound.ownerIncarnationId.equals(ownerIncarnationId);
    }

    private boolean matches(LifecycleCheckpoint checkpoint) {
      return checkpoint.getMode() == ExecutionMode.LOCAL_AMS_MAINTENANCE
          && (checkpoint.getPhase() == ControlPhase.EXECUTING
              || checkpoint.getPhase() == ControlPhase.DRAINING)
          && processId == checkpoint.getProcessId()
          && ownerNodeKey.equals(checkpoint.getLocalOwnerNodeKey())
          && ownerIncarnationId.equals(checkpoint.getLocalOwnerIncarnationId());
    }

    public String encode() {
      return JacksonUtil.toJSONString(this);
    }

    public static LocalExitReceipt decode(String json) {
      try {
        return JSON.readValue(json, LocalExitReceipt.class);
      } catch (IOException invalid) {
        throw new IllegalArgumentException("Invalid local exit receipt", invalid);
      }
    }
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
