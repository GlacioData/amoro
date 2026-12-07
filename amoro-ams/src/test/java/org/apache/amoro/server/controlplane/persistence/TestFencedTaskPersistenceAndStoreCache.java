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

package org.apache.amoro.server.controlplane.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.optimizing.MetricsSummary;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.DefaultTableRuntimeStore;
import org.apache.amoro.server.table.TableRuntimeHandler;
import org.apache.amoro.server.table.blocker.ActiveBlockerCache;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableIdentifier;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.mapping.SqlCommandType;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Verifies PR-10 persistence primitives on Java 11 + Derby: portable {@code
 * lockTableRuntimeAtEpoch} across MySQL/PostgreSQL/Derby dialects, shared-transaction fenced task
 * updates (including {@code attempt_id > Integer.MAX_VALUE}, {@code completeAndRetryTaskFenced},
 * and null payload/summary round-trip), {@code table_lifecycle} state-key protection, {@link
 * DefaultTableRuntimeStore} immutability/monotonicity/config short-circuit, and {@link
 * ActiveBlockerCache} CAS invalidation.
 */
class TestFencedTaskPersistenceAndStoreCache {

  private static final ControlPlaneDerbyFixture DERBY = new ControlPlaneDerbyFixture();
  private final Db db = new Db();

  @AfterEach
  void tearDown() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @Test
  void protectedStateKeysAlwaysIncludeTableLifecycle() {
    assertTrue(DefaultTableRuntimeStore.PROTECTED_STATE_KEYS.contains(TableTransitions.STATE_KEY));
    assertTrue(DefaultTableRuntimeStore.PROTECTED_STATE_KEYS.contains(VersionPinStore.STATE_KEY));
    assertTrue(
        DefaultTableRuntimeStore.PROTECTED_STATE_KEYS.contains(CommitReceiptStore.STATE_KEY));
    assertTrue(DefaultTableRuntimeStore.PROTECTED_STATE_KEYS.contains(ActionLaneStore.STATE_KEY));

    ServerTableIdentifier id = DERBY.createTable("lifecycle_protected", TableFormat.ICEBERG, 1L);
    TableRuntimeMeta meta = db.selectRuntime(id.getId());
    db.saveState(id.getId(), TableTransitions.STATE_KEY, "{\"phase\":\"IDLE\"}");
    db.saveState(id.getId(), "obsolete_key", "stale");

    StateKey<String> keptKey = StateKey.stateKey("kept_key").stringType().defaultValue("init");
    List<TableRuntimeState> restored = db.selectStates(Collections.singletonList(id.getId()));
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(id, meta, Collections.singletonList(keptKey), restored);

    assertEquals("init", store.getState(keptKey));
    assertNotNull(db.getState(id.getId(), TableTransitions.STATE_KEY));
    assertNull(db.getState(id.getId(), "obsolete_key"));
  }

  @Test
  void lockTableRuntimeAtEpochRoutesForUpdateOnMysqlAndPostgresAndUpdateOnDerby() throws Exception {
    String stmtId = TableRuntimeMapper.class.getName() + ".lockTableRuntimeAtEpochInternal";
    for (String product : Arrays.asList("MySQL", "PostgreSQL")) {
      Configuration config = initProviderConfiguration(product);
      MappedStatement stmt = config.getMappedStatement(stmtId);
      assertEquals(SqlCommandType.SELECT, stmt.getSqlCommandType());
      assertTrue(
          stmt.getBoundSql(Collections.emptyMap()).getSql().contains("FOR UPDATE"),
          "Expected SELECT ... FOR UPDATE for " + product);
    }
    Configuration derbyConfig = initProviderConfiguration("Apache Derby");
    MappedStatement derbyStmt = derbyConfig.getMappedStatement(stmtId);
    assertEquals(SqlCommandType.UPDATE, derbyStmt.getSqlCommandType());
  }

  private static Configuration initProviderConfiguration(String databaseProductName)
      throws Exception {
    DataSource dataSource = mock(DataSource.class);
    Connection connection = mock(Connection.class);
    DatabaseMetaData metaData = mock(DatabaseMetaData.class);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.getMetaData()).thenReturn(metaData);
    when(metaData.getDatabaseProductName()).thenReturn(databaseProductName);
    SqlSessionFactoryProvider provider = new SqlSessionFactoryProvider();
    provider.init(dataSource);
    return provider.get().getConfiguration();
  }

  @Test
  void lockTableRuntimeAtEpochAndAllFencedTaskSqlTransitionsWorkAtomically() throws Exception {
    long tableId = 90_001L;
    long processId = 90_101L;
    db.insertRuntime(tableId, 3L);
    db.insertPlannedTask(processId, 1, tableId);
    db.insertPlannedTask(processId, 2, tableId);

    // 1. Wrong shard epoch inside shared non-autocommit transaction fails lock-first without
    // mutating
    assertThrows(
        PersistenceException.class,
        () ->
            db.scheduleWithinEpochTransaction(
                tableId, 2L, processId, 1, "tok-stale", 1, 1L, Collections.emptyMap(), false));
    assertEquals("PLANNED", db.readTaskStatus(processId, 1));
    assertEquals(0L, db.attemptId(processId, 1));

    // 2. Rollback after lock + schedule in shared non-autocommit transaction leaves row untouched
    assertThrows(
        PersistenceException.class,
        () ->
            db.scheduleWithinEpochTransaction(
                tableId, 3L, processId, 1, "tok-rollback", 1, 1L, Collections.emptyMap(), true));
    assertEquals("PLANNED", db.readTaskStatus(processId, 1));
    assertEquals(0L, db.attemptId(processId, 1));

    // 3. Matching shard epoch in shared transaction commits atomically (also with null properties)
    assertEquals(
        1,
        db.scheduleWithinEpochTransaction(tableId, 3L, processId, 1, "tok-1", 1, 1L, null, false));
    assertEquals("SCHEDULED", db.readTaskStatus(processId, 1));
    assertEquals(1L, db.attemptId(processId, 1));

    // Re-scheduling already SCHEDULED task fails CAS
    assertEquals(0, db.schedule(processId, 1, "tok-2", 2, 1L, System.currentTimeMillis(), null));

    // 3. Ack task 1: wrong attempt/token fails, exact match succeeds
    assertEquals(0, db.ack(processId, 1, "tok-wrong", 1, 1L));
    assertEquals(0, db.ack(processId, 1, "tok-1", 1, 2L));
    assertEquals(1, db.ack(processId, 1, "tok-1", 1, 1L));

    // 4. Atomic completeAndRetryTaskFenced transitions ACKED -> PLANNED with failure diagnostics
    MetricsSummary retrySummary = new MetricsSummary();
    assertEquals(
        1,
        db.completeAndRetry(
            processId, 1, "tok-1", 1, 1L, 120L, 1, retrySummary, "transient io error"));
    TaskRowSnapshot afterRetry = db.readTaskSnapshot(processId, 1);
    assertEquals("PLANNED", afterRetry.status);
    assertNull(afterRetry.optimizerToken);
    assertEquals(-1, afterRetry.threadId);
    assertTrue(afterRetry.startTimeNull);
    assertTrue(afterRetry.endTimeNull);
    assertEquals(120L, afterRetry.costTime);
    assertEquals(1, afterRetry.retryNum);
    assertEquals("transient io error", afterRetry.failReason);

    // 5. Timeout reset increments timeout_retry_count and resets back to PLANNED
    Map<String, String> props = new HashMap<>();
    props.put("task-attempt-id", "2");
    assertEquals(1, db.schedule(processId, 1, "tok-1", 1, 2L, System.currentTimeMillis(), props));
    assertEquals(1, db.ack(processId, 1, "tok-1", 1, 2L));
    assertEquals(1, db.reset(processId, 1, 2L, true));
    assertEquals(1, db.timeoutRetryCount(processId, 1));

    // 6. Non-timeout reset keeps timeout_retry_count unchanged
    props.put("task-attempt-id", "3");
    assertEquals(1, db.schedule(processId, 1, "tok-1", 1, 3L, System.currentTimeMillis(), props));
    assertEquals(1, db.reset(processId, 1, 3L, false));
    assertEquals(1, db.timeoutRetryCount(processId, 1));

    // 7. 64-bit attempt_id > Integer.MAX_VALUE + null rewriteOutput/metricsSummary/failReason
    long largeAttempt = 3_000_000_000L;
    assertEquals(1, db.backfillAttempt(processId, 1, largeAttempt));
    assertEquals(largeAttempt, db.attemptId(processId, 1));
    assertEquals(0, db.backfillAttempt(processId, 1, largeAttempt - 1L));
    long nextLargeAttempt = largeAttempt + 1L;
    props.put("task-attempt-id", Long.toString(nextLargeAttempt));
    assertEquals(
        1,
        db.scheduleWithinEpochTransaction(
            tableId, 3L, processId, 1, "tok-1", 1, nextLargeAttempt, props, false));
    assertEquals(1, db.ack(processId, 1, "tok-1", 1, nextLargeAttempt));
    // Stale attempt completion is rejected
    assertEquals(
        0,
        db.complete(
            processId,
            1,
            "tok-1",
            1,
            largeAttempt,
            TaskRuntime.Status.SUCCESS,
            System.currentTimeMillis()));
    // Exact 64-bit attempt completion with null rewriteOutput/metricsSummary/failReason succeeds
    assertEquals(
        1,
        db.complete(
            processId,
            1,
            "tok-1",
            1,
            nextLargeAttempt,
            TaskRuntime.Status.SUCCESS,
            System.currentTimeMillis()));
    TaskRowSnapshot completed = db.readTaskSnapshot(processId, 1);
    assertEquals("SUCCESS", completed.status);
    assertNull(completed.optimizerToken);
    assertEquals(-1, completed.threadId);
    assertTrue(completed.rewriteOutputNull);
    assertNull(completed.metricsSummaryRaw);
    assertNull(completed.failReason);

    // 8. Task 2 scheduled, timed out to FAILED via failTimedOutTaskFenced
    props.put("task-attempt-id", "1");
    assertEquals(1, db.schedule(processId, 2, "tok-2", 2, 1L, System.currentTimeMillis(), props));
    assertEquals(
        1, db.failTimedOut(processId, 2, 1L, System.currentTimeMillis(), "poison timeout"));
    assertEquals(1, db.timeoutRetryCount(processId, 2));

    // 9. Task 3 PLANNED + Task 4 SCHEDULED batch-canceled via cancelUnfinishedTasksFenced
    db.insertPlannedTask(processId, 3, tableId);
    db.insertPlannedTask(processId, 4, tableId);
    assertEquals(1, db.schedule(processId, 4, "tok-4", 4, 1L, System.currentTimeMillis(), props));
    assertEquals(
        2, db.cancelUnfinished(tableId, processId, System.currentTimeMillis(), "canceled"));
  }

  @Test
  void defaultTableRuntimeStoreEnforcesImmutabilityMonotonicityAndConfigShortCircuit() {
    ServerTableIdentifier id = DERBY.createTable("store_cache_test", TableFormat.ICEBERG, 2L);
    TableRuntimeMeta meta = db.selectRuntime(id.getId());
    AtomicInteger parseCount = new AtomicInteger();
    StateKey<String> immutableKey =
        new StateKey<>(
            "tracked_state",
            "v0",
            Function.identity(),
            raw -> {
              parseCount.incrementAndGet();
              return "parsed:" + raw;
            });
    StateKey<Map<String, String>> mutableMapKey = StateKey.stateKey("mutable_map").propertiesType();
    StateKey<MutableBigDecimal> mutableDecimalKey =
        new StateKey<>(
            "mutable_decimal",
            new MutableBigDecimal("1"),
            BigDecimal::toString,
            MutableBigDecimal::new);
    StateKey<Long> processIdKey = StateKey.stateKey("process_id").longType().defaultValue(0L);
    db.saveState(id.getId(), processIdKey.getKey(), "0");
    TableRuntimeState restoredPidDto = db.getState(id.getId(), processIdKey.getKey());
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(
            id,
            meta,
            Arrays.asList(immutableKey, mutableMapKey, mutableDecimalKey, processIdKey),
            Collections.singletonList(restoredPidDto));
    // Mutating caller-supplied DTO passed into restoreStates must not mutate store state
    restoredPidDto.setStateValue("888");
    assertEquals(0L, store.getState(processIdKey).longValue());

    AtomicInteger configChangedCalls = new AtomicInteger();
    AtomicInteger statusChangedCalls = new AtomicInteger();
    store.setTableRuntime(mock(TableRuntime.class));
    store.setRuntimeHandler(
        new TableRuntimeHandler() {
          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, OptimizingStatus originalStatus) {
            statusChangedCalls.incrementAndGet();
          }

          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, TableConfiguration originalConfig) {
            configChangedCalls.incrementAndGet();
          }
        });

    // Initial config update writes once and invokes handler once
    store.begin().updateTableConfig(cfg -> cfg.put("self-optimizing.enabled", "true")).commit();
    assertEquals(1, configChangedCalls.get());
    assertEquals(1L, db.selectRuntime(id.getId()).getStateVersion());

    TableConfiguration cachedConfig = store.getTableConfiguration();
    assertSame(cachedConfig, store.getTableConfiguration());

    // Equivalent config update short-circuits: 0 DB writes, 0 state_version bumps, 0 callbacks
    store
        .begin()
        .updateTableConfig(
            cfg -> {
              cfg.clear();
              cfg.put("self-optimizing.enabled", "true");
            })
        .commit();
    assertEquals(1, configChangedCalls.get());
    assertEquals(1L, db.selectRuntime(id.getId()).getStateVersion());
    assertSame(cachedConfig, store.getTableConfiguration());

    // Unchanged updateStatusCode retains DB CAS fence (state_version bumps) without status callback
    int currentCode = store.getStatusCode();
    store.begin().updateStatusCode(ignored -> currentCode).commit();
    assertEquals(0, statusChangedCalls.get());
    assertEquals(2L, db.selectRuntime(id.getId()).getStateVersion());
    assertSame(cachedConfig, store.getTableConfiguration());

    // Actual config mutation invalidates cached TableConfiguration and invokes handler
    store.begin().updateTableConfig(cfg -> cfg.put("self-optimizing.enabled", "false")).commit();
    assertEquals(2, configChangedCalls.get());
    assertEquals(3L, db.selectRuntime(id.getId()).getStateVersion());
    TableConfiguration updatedConfig = store.getTableConfiguration();
    assertNotSame(cachedConfig, updatedConfig);
    assertFalse(updatedConfig.getOptimizingConfig().isEnabled());
    assertSame(updatedConfig, store.getTableConfiguration());

    // Immutable String StateKey is cached until state changes
    assertEquals("parsed:v0", store.getState(immutableKey));
    assertEquals("parsed:v0", store.getState(immutableKey));
    assertEquals(1, parseCount.get());

    store.begin().updateState(immutableKey, ignored -> "v1").commit();
    int parsesAfterUpdate = parseCount.get();
    assertEquals("parsed:v1", store.getState(immutableKey));
    assertEquals("parsed:v1", store.getState(immutableKey));
    assertEquals(parsesAfterUpdate + 1, parseCount.get());

    // Mutable Map StateKey is NEVER cached by reference: caller mutation cannot leak
    store
        .begin()
        .updateState(
            mutableMapKey,
            map -> {
              Map<String, String> next = new HashMap<>(map);
              next.put("safe", "yes");
              return next;
            })
        .commit();
    Map<String, String> firstRead = store.getState(mutableMapKey);
    firstRead.put("poison", "corrupted");
    Map<String, String> secondRead = store.getState(mutableMapKey);
    assertEquals("yes", secondRead.get("safe"));
    assertFalse(secondRead.containsKey("poison"));

    // Mutable BigDecimal subclass is NEVER cached by reference
    MutableBigDecimal firstDecimal = store.getState(mutableDecimalKey);
    firstDecimal.tag = "mutated";
    MutableBigDecimal secondDecimal = store.getState(mutableDecimalKey);
    assertNotSame(firstDecimal, secondDecimal);
    assertEquals("clean", secondDecimal.tag);

    // publishCommittedState enforces tableId, monotonic version, and defensive copy isolation
    assertEquals(0L, store.getState(processIdKey).longValue());
    TableRuntimeState committedPid = db.getState(id.getId(), processIdKey.getKey());
    committedPid.setStateValue("42");
    committedPid.setStateVersion(committedPid.getStateVersion() + 2L);
    assertTrue(store.publishCommittedState(committedPid));
    assertEquals(42L, store.getState(processIdKey).longValue());

    // Mutating caller's DTO after publication must not affect the store's private snapshot
    committedPid.setStateValue("999");
    assertEquals(42L, store.getState(processIdKey).longValue());

    // Lower stateVersion regression must be rejected
    TableRuntimeState stalePid = new TableRuntimeState();
    stalePid.setStateId(committedPid.getStateId());
    stalePid.setTableId(id.getId());
    stalePid.setStateKey(processIdKey.getKey());
    stalePid.setStateValue("7");
    stalePid.setStateVersion(committedPid.getStateVersion() - 1L);
    assertFalse(store.publishCommittedState(stalePid));
    assertEquals(42L, store.getState(processIdKey).longValue());

    // Wrong tableId must be rejected loudly
    TableRuntimeState foreignState = new TableRuntimeState();
    foreignState.setTableId(id.getId() + 999L);
    foreignState.setStateKey(processIdKey.getKey());
    foreignState.setStateValue("100");
    foreignState.setStateVersion(99L);
    assertThrows(IllegalArgumentException.class, () -> store.publishCommittedState(foreignState));
  }

  @Test
  void activeBlockerCacheServesDefensiveCopiesAndNeverCachesStaleRowsOnConcurrentInvalidate()
      throws Exception {
    ActiveBlockerCache dbBacked = new ActiveBlockerCache(5_000L);
    TableIdentifier tid = TableIdentifier.of("cat", "db", "tbl");
    assertTrue(dbBacked.getActiveBlockers(tid).isEmpty());
    dbBacked.invalidate();
    assertTrue(dbBacked.getActiveBlockers(tid).isEmpty());

    // Real DB-backed load + invalidate round-trip via independent auto-commit SqlSession
    TableBlocker committed =
        blocker("cat", "db", "tbl", 0L, System.currentTimeMillis() + 60_000L, "committed");
    db.insertBlocker(committed);
    dbBacked.invalidate();
    assertEquals(1, dbBacked.getActiveBlockers(tid).size());
    assertTrue(dbBacked.isBlocked(tid, BlockableOperation.OPTIMIZE));

    // Querying ActiveBlockerCache while an outer NestedSqlSession is active and later rolled back
    // uses an independent auto-commit session and leaves the outer rollback semantics intact.
    long rollbackTableId = 90_999L;
    assertThrows(
        PersistenceException.class,
        () -> db.queryCacheInsideRolledBackTransaction(rollbackTableId, dbBacked, tid));
    assertNull(db.selectRuntime(rollbackTableId));
    assertEquals(1, dbBacked.getActiveBlockers(tid).size());

    db.deleteTableBlockers(tid);
    dbBacked.invalidate();
    assertTrue(dbBacked.getActiveBlockers(tid).isEmpty());

    AtomicLong wallMs = new AtomicLong(1_000L);
    AtomicLong monoNs = new AtomicLong(0L);
    AtomicInteger dbLoads = new AtomicInteger();

    TableBlocker staleBlocker = blocker("cat", "db", "tbl", 1L, 5_000L, "v1");
    TableBlocker freshBlocker = blocker("cat", "db", "tbl", 2L, 5_000L, "v2");
    AtomicReference<List<TableBlocker>> backingRows =
        new AtomicReference<>(Collections.singletonList(staleBlocker));

    CountDownLatch firstLoadEntered = new CountDownLatch(1);
    CountDownLatch allowFirstLoadReturn = new CountDownLatch(1);
    ActiveBlockerCache cache =
        new ActiveBlockerCache(
            1_500L,
            wallMs::get,
            monoNs::get,
            now -> {
              int call = dbLoads.incrementAndGet();
              List<TableBlocker> snapshot = backingRows.get();
              if (call == 1) {
                firstLoadEntered.countDown();
                try {
                  assertTrue(allowFirstLoadReturn.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new AssertionError(e);
                }
              }
              return snapshot;
            });

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<List<TableBlocker>> reloadFuture = executor.submit(() -> cache.getActiveBlockers(tid));
      assertTrue(firstLoadEntered.await(5, TimeUnit.SECONDS));

      // Mutate backing DB rows and invalidate while call #1 is in flight
      backingRows.set(Collections.singletonList(freshBlocker));
      cache.invalidate();
      allowFirstLoadReturn.countDown();

      List<TableBlocker> observed = reloadFuture.get(5, TimeUnit.SECONDS);
      assertEquals(1, observed.size());
      assertEquals(2L, observed.get(0).getBlockerId());
      assertEquals("v2", observed.get(0).getProperties().get("version"));
      assertEquals(2, dbLoads.get());

      // Mutating returned TableBlocker must not pollute cached state
      observed.get(0).setExpirationTime(0L);
      observed.get(0).getOperations().clear();
      observed.get(0).getProperties().put("version", "tampered");

      List<TableBlocker> cachedAgain = cache.getActiveBlockers(tid);
      assertEquals(1, cachedAgain.size());
      assertEquals(2L, cachedAgain.get(0).getBlockerId());
      assertEquals("v2", cachedAgain.get(0).getProperties().get("version"));
      assertTrue(cache.isBlocked(tid, BlockableOperation.OPTIMIZE));
      assertEquals(2, dbLoads.get());

      // Post-refresh expiration check filters expired blockers without extra DB load
      wallMs.set(6_000L);
      assertTrue(cache.getActiveBlockers(tid).isEmpty());
      assertFalse(cache.isBlocked(tid, BlockableOperation.OPTIMIZE));
      assertEquals(2, dbLoads.get());

      // Advancing monotonic clock past TTL forces reload
      wallMs.set(1_200L);
      monoNs.addAndGet(TimeUnit.MILLISECONDS.toNanos(1_500L));
      assertTrue(cache.isBlocked(tid, BlockableOperation.OPTIMIZE));
      assertEquals(3, dbLoads.get());
    } finally {
      executor.shutdownNow();
    }
  }

  private static TableBlocker blocker(
      String catalog, String db, String table, long id, long expirationTime, String versionProp) {
    TableBlocker blocker = new TableBlocker();
    blocker.setCatalog(catalog);
    blocker.setDatabase(db);
    blocker.setTableName(table);
    blocker.setBlockerId(id);
    blocker.setOperations(Collections.singletonList(BlockableOperation.OPTIMIZE.name()));
    blocker.setExpirationTime(expirationTime);
    Map<String, String> props = new HashMap<>();
    props.put("version", versionProp);
    blocker.setProperties(props);
    return blocker;
  }

  private static final class MutableBigDecimal extends BigDecimal {
    private String tag = "clean";

    private MutableBigDecimal(String val) {
      super(val);
    }
  }

  private static final class TaskRowSnapshot {
    private final String status;
    private final String optimizerToken;
    private final int threadId;
    private final boolean startTimeNull;
    private final boolean endTimeNull;
    private final long costTime;
    private final int retryNum;
    private final boolean rewriteOutputNull;
    private final String metricsSummaryRaw;
    private final String failReason;

    private TaskRowSnapshot(
        String status,
        String optimizerToken,
        int threadId,
        boolean startTimeNull,
        boolean endTimeNull,
        long costTime,
        int retryNum,
        boolean rewriteOutputNull,
        String metricsSummaryRaw,
        String failReason) {
      this.status = status;
      this.optimizerToken = optimizerToken;
      this.threadId = threadId;
      this.startTimeNull = startTimeNull;
      this.endTimeNull = endTimeNull;
      this.costTime = costTime;
      this.retryNum = retryNum;
      this.rewriteOutputNull = rewriteOutputNull;
      this.metricsSummaryRaw = metricsSummaryRaw;
      this.failReason = failReason;
    }
  }

  private static final class Db extends PersistentBase {

    void insertRuntime(long tableId, long shardEpoch) {
      TableRuntimeMeta meta = new TableRuntimeMeta();
      meta.setTableId(tableId);
      meta.setGroupName("default");
      meta.setStatusCode(700);
      meta.setStatusCodeUpdateTime(System.currentTimeMillis());
      meta.setTableConfig(Collections.emptyMap());
      meta.setBucketId("b0");
      meta.setStateVersion(0L);
      meta.setShardEpoch(shardEpoch);
      doAs(TableRuntimeMapper.class, m -> m.insertRuntime(meta));
    }

    TableRuntimeMeta selectRuntime(long tableId) {
      return getAs(TableRuntimeMapper.class, m -> m.selectRuntime(tableId));
    }

    void saveState(long tableId, String stateKey, String stateValue) {
      doAs(TableRuntimeMapper.class, m -> m.saveState(tableId, stateKey, stateValue));
    }

    TableRuntimeState getState(long tableId, String stateKey) {
      return getAs(TableRuntimeMapper.class, m -> m.getState(tableId, stateKey));
    }

    List<TableRuntimeState> selectStates(List<Long> tableIds) {
      return getAs(TableRuntimeMapper.class, m -> m.selectStatesByTableIds(tableIds));
    }

    void insertBlocker(TableBlocker blocker) {
      doAs(TableBlockerMapper.class, m -> m.insert(blocker));
    }

    void deleteTableBlockers(TableIdentifier tid) {
      doAs(
          TableBlockerMapper.class,
          m -> m.deleteTableBlockers(tid.getCatalog(), tid.getDatabase(), tid.getTableName()));
    }

    void queryCacheInsideRolledBackTransaction(
        long rollbackTableId, ActiveBlockerCache cache, TableIdentifier tid) {
      doAsTransaction(
          () -> {
            insertRuntime(rollbackTableId, 1L);
            cache.invalidate();
            assertEquals(1, cache.getActiveBlockers(tid).size());
            throw new IllegalStateException("Force rollback after reading ActiveBlockerCache");
          });
    }

    void insertPlannedTask(long processId, int taskId, long tableId) {
      try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true);
          PreparedStatement statement =
              session
                  .getConnection()
                  .prepareStatement(
                      "INSERT INTO task_runtime (process_id, task_id, retry_num, table_id, status)"
                          + " VALUES (?, ?, 0, ?, 'PLANNED')")) {
        statement.setLong(1, processId);
        statement.setInt(2, taskId);
        statement.setLong(3, tableId);
        statement.executeUpdate();
      } catch (SQLException e) {
        throw new IllegalStateException("Failed to insert planned task row", e);
      }
    }

    int scheduleWithinEpochTransaction(
        long tableId,
        long expectedShardEpoch,
        long pid,
        int tid,
        String tok,
        int threadId,
        long nextAttemptId,
        Map<String, String> props,
        boolean forceRollbackAfterUpdate) {
      AtomicInteger scheduled = new AtomicInteger();
      doAsTransaction(
          () -> {
            int locked =
                updateAs(
                        TableRuntimeMapper.class,
                        m -> m.lockTableRuntimeAtEpoch(tableId, expectedShardEpoch))
                    .intValue();
            if (locked != 1) {
              throw new RuntimeStateConflictException(tableId, "table_runtime");
            }
            int updated =
                updateAs(
                        OptimizingProcessMapper.class,
                        m ->
                            m.scheduleTaskFenced(
                                pid,
                                tid,
                                tok,
                                threadId,
                                nextAttemptId,
                                System.currentTimeMillis(),
                                props))
                    .intValue();
            if (forceRollbackAfterUpdate) {
              throw new IllegalStateException("Injected failure to verify transaction rollback");
            }
            scheduled.set(updated);
          });
      return scheduled.get();
    }

    int schedule(
        long pid,
        int tid,
        String tok,
        int threadId,
        long nextAttemptId,
        long startTime,
        Map<String, String> props) {
      return updateAs(
              OptimizingProcessMapper.class,
              m -> m.scheduleTaskFenced(pid, tid, tok, threadId, nextAttemptId, startTime, props))
          .intValue();
    }

    int ack(long pid, int tid, String tok, int threadId, long attemptId) {
      return updateAs(
              OptimizingProcessMapper.class,
              m -> m.ackTaskFenced(pid, tid, tok, threadId, attemptId))
          .intValue();
    }

    int complete(
        long pid,
        int tid,
        String tok,
        int threadId,
        long attemptId,
        TaskRuntime.Status targetStatus,
        long endTime) {
      return updateAs(
              OptimizingProcessMapper.class,
              m ->
                  m.completeTaskFenced(
                      pid,
                      tid,
                      tok,
                      threadId,
                      attemptId,
                      targetStatus,
                      endTime,
                      10L,
                      1,
                      null,
                      null,
                      null))
          .intValue();
    }

    int completeAndRetry(
        long pid,
        int tid,
        String tok,
        int threadId,
        long attemptId,
        long costTime,
        int retryNum,
        Object metricsSummary,
        String failReason) {
      return updateAs(
              OptimizingProcessMapper.class,
              m ->
                  m.completeAndRetryTaskFenced(
                      pid,
                      tid,
                      tok,
                      threadId,
                      attemptId,
                      costTime,
                      retryNum,
                      metricsSummary,
                      failReason))
          .intValue();
    }

    int reset(long pid, int tid, long attemptId, boolean incrementTimeoutRetry) {
      return updateAs(
              OptimizingProcessMapper.class,
              m -> m.resetTaskFenced(pid, tid, attemptId, incrementTimeoutRetry))
          .intValue();
    }

    int failTimedOut(long pid, int tid, long attemptId, long endTime, String failReason) {
      return updateAs(
              OptimizingProcessMapper.class,
              m -> m.failTimedOutTaskFenced(pid, tid, attemptId, endTime, failReason))
          .intValue();
    }

    int cancelUnfinished(long tableId, long pid, long finishTime, String failReason) {
      return updateAs(
              OptimizingProcessMapper.class,
              m -> m.cancelUnfinishedTasksFenced(tableId, pid, finishTime, failReason))
          .intValue();
    }

    int backfillAttempt(long pid, int tid, long attemptId) {
      return updateAs(
              OptimizingProcessMapper.class, m -> m.backfillTaskAttemptId(pid, tid, attemptId))
          .intValue();
    }

    long attemptId(long pid, int tid) {
      Long val = getAs(OptimizingProcessMapper.class, m -> m.selectTaskAttemptId(pid, tid));
      return val == null ? -1L : val;
    }

    int timeoutRetryCount(long pid, int tid) {
      Integer val =
          getAs(OptimizingProcessMapper.class, m -> m.selectTaskTimeoutRetryCount(pid, tid));
      return val == null ? -1 : val;
    }

    String readTaskStatus(long pid, int tid) throws SQLException {
      return readTaskSnapshot(pid, tid).status;
    }

    TaskRowSnapshot readTaskSnapshot(long pid, int tid) throws SQLException {
      try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true);
          PreparedStatement stmt =
              session
                  .getConnection()
                  .prepareStatement(
                      "SELECT status, optimizer_token, thread_id, start_time, end_time, cost_time,"
                          + " retry_num, rewrite_output, metrics_summary, fail_reason"
                          + " FROM task_runtime WHERE process_id = ? AND task_id = ?")) {
        stmt.setLong(1, pid);
        stmt.setInt(2, tid);
        try (ResultSet rs = stmt.executeQuery()) {
          assertTrue(rs.next());
          return new TaskRowSnapshot(
              rs.getString(1),
              rs.getString(2),
              rs.getInt(3),
              rs.getTimestamp(4) == null,
              rs.getTimestamp(5) == null,
              rs.getLong(6),
              rs.getInt(7),
              rs.getBytes(8) == null,
              rs.getString(9),
              rs.getString(10));
        }
      }
    }
  }
}
