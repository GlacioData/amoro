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

package org.apache.amoro.server.table;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SingleConnectionDerby;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.table.TableRuntimeStore;
import org.junit.Assert;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

public class TestDefaultTableRuntimeStore {

  StateKey<String> key1 = StateKey.stateKey("key1").stringType().defaultValue("default1");
  StateKey<String> key2 = StateKey.stateKey("key2").stringType().defaultValue("default2");
  StateKey<String> key3 = StateKey.stateKey("key3").stringType().defaultValue("default3");

  List<StateKey<?>> requiredKeys = Lists.newArrayList(key1, key2, key3);

  private Persistence persistence;
  private TableRuntimeMeta meta;
  private ServerTableIdentifier tableIdentifier;

  @BeforeAll
  static void initializeDerby() {
    new DerbyPersistence();
  }

  @Test
  void ownerReadsUseOnlyCommittedMemoryAndCompletionDetachesAfterCommit() {
    AtomicInteger databaseSessions = new AtomicInteger();
    DefaultTableRuntimeStore store = newOptimizingStore();
    DefaultTableRuntime runtime =
        new DefaultTableRuntime(store, () -> null) {
          @Override
          protected NestedSqlSession beginSession() {
            databaseSessions.incrementAndGet();
            return super.beginSession();
          }
        };
    OptimizingProcess process = Mockito.mock(OptimizingProcess.class);
    Mockito.when(process.getProcessId()).thenReturn(41L);
    Mockito.when(process.getOptimizingType()).thenReturn(OptimizingType.MINOR);
    persistence.transaction(
        () -> {
          Assert.assertTrue(runtime.tryAcquireProcessOwner(41L));
          Assert.assertEquals(0L, runtime.getProcessId());
        });
    Assert.assertEquals(41L, runtime.getProcessId());
    runtime.attachRecoveredProcess(process);

    int sessionsAfterLoad = databaseSessions.get();
    for (int read = 0; read < 100; read++) {
      Assert.assertEquals(41L, runtime.getProcessId());
    }
    Assert.assertEquals(sessionsAfterLoad, databaseSessions.get());
    Assert.assertEquals(
        41L, new DefaultTableRuntime(newOptimizingStore(), () -> null).getProcessId());

    Assert.assertThrows(
        PersistenceException.class,
        () ->
            persistence.transaction(
                () -> {
                  runtime.completeProcessStrict(process, true);
                  Assert.assertSame(process, runtime.getOptimizingProcess());
                  Assert.assertEquals(41L, runtime.getProcessId());
                  throw new IllegalStateException("force rollback");
                }));
    Assert.assertSame(process, runtime.getOptimizingProcess());
    Assert.assertEquals(41L, runtime.getProcessId());

    persistence.transaction(
        () -> {
          runtime.completeProcessStrict(process, true);
          Assert.assertSame(process, runtime.getOptimizingProcess());
          Assert.assertEquals(41L, runtime.getProcessId());
        });
    Assert.assertNull(runtime.getOptimizingProcess());
    Assert.assertEquals(0L, runtime.getProcessId());
    Assert.assertThrows(
        OptimizingOwnerConflictException.class, () -> runtime.completeProcessStrict(process, true));
  }

  @Test
  void quotaReadToleratesConcurrentProcessDetachment() throws Exception {
    DefaultTableRuntime runtime = new DefaultTableRuntime(newOptimizingStore(), () -> null);
    OptimizingProcess process = Mockito.mock(OptimizingProcess.class);
    java.util.concurrent.ExecutorService executor =
        java.util.concurrent.Executors.newSingleThreadExecutor();
    try {
      java.util.concurrent.Future<?> changes =
          executor.submit(
              () -> {
                for (int index = 0; index < 10000; index++) {
                  runtime.publishManagedProcess(process);
                  runtime.publishManagedProcess(null);
                }
              });
      for (int index = 0; index < 10000; index++) {
        Assert.assertEquals(0, runtime.calculateQuotaOccupy(() -> 1), 0);
      }
      changes.get(5, java.util.concurrent.TimeUnit.SECONDS);
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void groupMetricsFollowTheCommittedNewGroup() {
    DefaultTableRuntime runtime = new DefaultTableRuntime(newOptimizingStore(), () -> null);
    MetricRegistry registry = new MetricRegistry();
    runtime.registerMetric(registry);
    AmoroTable<?> table = Mockito.mock(AmoroTable.class);
    Mockito.when(table.properties())
        .thenReturn(Collections.singletonMap(TableProperties.SELF_OPTIMIZING_GROUP, "new"));
    try {
      assertOptimizingGroupMetric(registry, "default");
      Assert.assertThrows(
          PersistenceException.class,
          () ->
              persistence.transaction(
                  () -> {
                    runtime.refresh(table);
                    assertOptimizingGroupMetric(registry, "default");
                    throw new IllegalStateException("force rollback");
                  }));
      assertOptimizingGroupMetric(registry, "default");
      persistence.transaction(
          () -> {
            runtime.refresh(table);
            assertOptimizingGroupMetric(registry, "default");
          });
      assertOptimizingGroupMetric(registry, "new");

      long committedVersion = persistence.runtime(tableIdentifier.getId()).getStateVersion();
      runtime.refresh(table);
      Assert.assertEquals(
          committedVersion, persistence.runtime(tableIdentifier.getId()).getStateVersion());
    } finally {
      runtime.unregisterMetric();
    }
  }

  private DefaultTableRuntimeStore newOptimizingStore() {
    List<StateKey<?>> keys = new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    keys.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    return new DefaultTableRuntimeStore(
        tableIdentifier, meta, keys, persistence.allState(tableIdentifier.getId()));
  }

  private static void assertOptimizingGroupMetric(MetricRegistry registry, String group) {
    List<String> groups =
        registry.getMetrics().keySet().stream()
            .filter(
                k -> k.getDefine().equals(TableOptimizingMetrics.TABLE_OPTIMIZING_STATUS_IN_IDLE))
            .map(k -> k.valueOfTag("group"))
            .collect(Collectors.toList());
    Assert.assertEquals(Collections.singletonList(group), groups);
  }

  @Test
  void nestedRuntimeHandlerCanQueryThroughASingleConnectionPool() throws Exception {
    try (SingleConnectionDerby pool = new SingleConnectionDerby()) {
      DefaultTableRuntimeStore store =
          new DefaultTableRuntimeStore(
              tableIdentifier, meta, requiredKeys, Collections.emptyList()) {
            @Override
            protected NestedSqlSession beginSession() {
              return pool.beginSession();
            }
          };
      AtomicInteger callbacks = new AtomicInteger();
      store.setTableRuntime(Mockito.mock(TableRuntime.class));
      store.setRuntimeHandler(
          new NoOpTableRuntimeHandler() {
            @Override
            public void handleTableChanged(TableRuntime runtime, OptimizingStatus previous) {
              Assert.assertFalse(NestedSqlSession.hasActiveSession());
              Assert.assertTrue(pool.runtimeCount() >= 1);
              callbacks.incrementAndGet();
            }
          });
      pool.transaction(
          () -> {
            pool.runtimeCount();
            store.begin().updateStatusCode(status -> OptimizingStatus.PENDING.getCode()).commit();
            Assert.assertEquals(0, callbacks.get());
          });
      Assert.assertEquals(1, callbacks.get());
    }
  }

  @Test
  void nestedRollbackNeverPublishesTheTransactionOverlay() throws Exception {
    DefaultTableRuntimeStore store = newStore();
    TableRuntimeHandler handler = Mockito.mock(TableRuntimeHandler.class);
    store.setRuntimeHandler(handler);
    ExecutorService observer = Executors.newSingleThreadExecutor();
    try {
      Assert.assertThrows(
          PersistenceException.class,
          () ->
              persistence.transaction(
                  () -> {
                    store
                        .begin()
                        .updateStatusCode(status -> OptimizingStatus.PENDING.getCode())
                        .updateGroup(group -> "tentative")
                        .updateState(key1, value -> "tentative")
                        .commit();
                    Assert.assertEquals("tentative", store.getGroupName());
                    Assert.assertEquals("tentative", store.getState(key1));
                    Assert.assertEquals("default", meta.getGroupName());
                    Assert.assertEquals(0, meta.getStateVersion());
                    Future<List<String>> observed =
                        observer.submit(
                            () -> Arrays.asList(store.getGroupName(), store.getState(key1)));
                    try {
                      Assert.assertEquals(
                          Arrays.asList("default", "default1"), observed.get(5, TimeUnit.SECONDS));
                    } catch (Exception e) {
                      throw new AssertionError(e);
                    }
                    Mockito.verifyNoInteractions(handler);
                    throw new PersistenceException("outer rollback");
                  }));
    } finally {
      observer.shutdownNow();
    }
    Assert.assertEquals("default", store.getGroupName());
    Assert.assertEquals("default1", store.getState(key1));
    Assert.assertEquals("default", persistence.runtime(tableIdentifier.getId()).getGroupName());
    Assert.assertEquals(0, meta.getStateVersion());
    Mockito.verifyNoInteractions(handler);
  }

  @Test
  void nestedCommitPublishesSuccessiveWritesAndInvokesHandlersOutsideTheSessionAndLock()
      throws Exception {
    DefaultTableRuntimeStore store = newStore();
    List<String> callbacks = new ArrayList<>();
    ExecutorService observer = Executors.newSingleThreadExecutor();
    store.setRuntimeHandler(
        new NoOpTableRuntimeHandler() {
          @Override
          public void handleTableChanged(TableRuntime runtime, OptimizingStatus previous) {
            Assert.assertFalse(NestedSqlSession.hasActiveSession());
            try {
              Assert.assertEquals(
                  "one-two",
                  observer
                      .submit(
                          () -> {
                            store.synchronizedInvoke(() -> {});
                            return store.getState(key1);
                          })
                      .get(5, TimeUnit.SECONDS));
            } catch (Exception e) {
              throw new AssertionError(e);
            }
            callbacks.add(store.getGroupName());
          }
        });
    try {
      persistence.transaction(
          () -> {
            store
                .begin()
                .updateStatusCode(status -> OptimizingStatus.PENDING.getCode())
                .updateGroup(group -> "one")
                .updateState(key1, value -> "one")
                .commit();
            store
                .begin()
                .updateGroup(group -> group + "-two")
                .updateState(key1, value -> value + "-two")
                .commit();
            Assert.assertEquals("one-two", store.getGroupName());
            Assert.assertEquals("default", meta.getGroupName());
            Assert.assertTrue(callbacks.isEmpty());
          });
    } finally {
      observer.shutdownNow();
    }
    Assert.assertEquals(Collections.singletonList("one-two"), callbacks);
    Assert.assertEquals("one-two", meta.getGroupName());
    Assert.assertEquals(2, meta.getStateVersion());
  }

  @BeforeEach
  public void before() {
    persistence = new Persistence();
    meta = new TableRuntimeMeta();
    meta.setGroupName("default");
    meta.setStatusCode(0);
    tableIdentifier = ServerTableIdentifier.of("catalog", "database", "table", TableFormat.ICEBERG);
    persistence.persistTableRuntimeMeta(tableIdentifier, meta);
  }

  @AfterEach
  public void after() {
    persistence.clean(tableIdentifier.getId());
  }

  @Test
  public void testInitialize() {
    persistence.insertState(tableIdentifier.getId(), "key1", "value1");
    persistence.insertState(tableIdentifier.getId(), "key2", "value2");
    persistence.insertState(tableIdentifier.getId(), "key", "value");

    TableRuntimeStore store =
        new DefaultTableRuntimeStore(
            tableIdentifier, meta, requiredKeys, persistence.allState(tableIdentifier.getId()));

    List<TableRuntimeState> states = persistence.allState(tableIdentifier.getId());
    Assert.assertEquals(3, states.size());
    Assert.assertEquals("value1", store.getState(key1));
    Assert.assertEquals("value2", store.getState(key2));
    Assert.assertEquals("default3", store.getState(key3));
    Assert.assertFalse(states.stream().anyMatch(s -> s.getStateKey().equals("key")));
    Assert.assertTrue(states.stream().anyMatch(s -> s.getStateKey().equals("key1")));
    Assert.assertTrue(states.stream().anyMatch(s -> s.getStateKey().equals("key2")));
    Assert.assertTrue(states.stream().anyMatch(s -> s.getStateKey().equals("key3")));
  }

  @Test
  public void testOperation() {
    TableRuntimeStore store =
        new DefaultTableRuntimeStore(tableIdentifier, meta, requiredKeys, Collections.emptyList());

    store
        .begin()
        .updateGroup(any -> "group1")
        .updateStatusCode(any -> 10086)
        .updateState(key1, any -> "value1")
        .updateTableConfig(any -> any.put("key", "conf"))
        .updateTableSummary(any -> any.setHealthScore(100))
        .commit();

    Assert.assertEquals("group1", store.getGroupName());
    Assert.assertEquals(10086, store.getStatusCode());
    Assert.assertEquals("value1", store.getState(key1));
    Assert.assertEquals("conf", store.getTableConfig().get("key"));
    Assert.assertEquals(100, meta.getTableSummary().getHealthScore());
  }

  @Test
  public void testOperationBreak() {
    TableRuntimeStore store =
        new DefaultTableRuntimeStore(tableIdentifier, meta, requiredKeys, Collections.emptyList());

    try {
      store
          .begin()
          .updateGroup(any -> "group1")
          .updateStatusCode(any -> 10086)
          .updateState(key1, any -> "value1")
          .updateTableConfig(any -> any.put("key", "conf"))
          .updateTableSummary(
              any -> {
                throw new RuntimeException("test");
              })
          .commit();
    } catch (Throwable t) {
      // ignore
    }
    Assert.assertEquals("default", store.getGroupName());
    Assert.assertEquals(0, store.getStatusCode());
    Assert.assertEquals("default1", store.getState(key1));
    Assert.assertFalse(store.getTableConfig().containsKey("key"));
    Assert.assertEquals(-1, meta.getTableSummary().getHealthScore());
  }

  @Test
  public void testOperationMvcc() {
    TableRuntimeStore store =
        new DefaultTableRuntimeStore(tableIdentifier, meta, requiredKeys, Collections.emptyList());
    store
        .begin()
        .updateGroup(any -> "group1")
        .updateStatusCode(any -> 10086)
        .updateState(key1, any -> "value1")
        .updateTableConfig(any -> any.put("key", "conf"))
        .updateTableSummary(any -> any.setHealthScore(100))
        .updateGroup(
            any -> {
              Assert.assertEquals("group1", any);
              return "group2";
            })
        .updateStatusCode(
            any -> {
              Assert.assertEquals(10086, any.intValue());
              return 10087;
            })
        .updateState(
            key1,
            any -> {
              Assert.assertEquals("value1", any);
              return "value2";
            })
        .updateState(
            key2,
            any -> {
              Assert.assertEquals("default2", any);
              return "value2";
            })
        .updateTableConfig(
            any -> {
              Assert.assertEquals("conf", any.get("key"));
              any.remove("key");
            })
        .updateTableSummary(
            any -> {
              Assert.assertEquals(100, any.getHealthScore());
              any.setHealthScore(1);
            })
        .commit();
    Assert.assertEquals("group2", store.getGroupName());
    Assert.assertEquals(10087, store.getStatusCode());
    Assert.assertEquals("value2", store.getState(key1));
    Assert.assertEquals("value2", store.getState(key2));
    Assert.assertFalse(store.getTableConfig().containsKey("key"));
    Assert.assertEquals(1, meta.getTableSummary().getHealthScore());
  }

  @Test
  public void testOperationSnapshotIsTakenWhenCommitAcquiresLock() {
    TableRuntimeStore store =
        new DefaultTableRuntimeStore(tableIdentifier, meta, requiredKeys, Collections.emptyList());
    TableRuntimeStore.TableRuntimeOperation delayedConfig =
        store.begin().updateTableConfig(config -> config.put("key", "conf"));

    store.begin().updateStatusCode(any -> 10086).commit();
    delayedConfig.commit();

    Assert.assertEquals(10086, store.getStatusCode());
    Assert.assertEquals("conf", store.getTableConfig().get("key"));
  }

  @Test
  public void testHandlerPersistenceStartsAfterOperationSessionCloses() {
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(tableIdentifier, meta, requiredKeys, Collections.emptyList());
    store.setTableRuntime(Mockito.mock(TableRuntime.class));
    store.setRuntimeHandler(
        new TableRuntimeHandler() {
          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, OptimizingStatus originalStatus) {}

          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, TableConfiguration originalConfig) {
            store.begin().updateState(key1, ignored -> "from-handler").commit();
          }
        });

    store.begin().updateTableConfig(config -> config.put("key", "conf")).commit();

    Assert.assertEquals("from-handler", store.getState(key1));
    Assert.assertEquals(
        "from-handler",
        persistence.allState(tableIdentifier.getId()).stream()
            .filter(state -> key1.getKey().equals(state.getStateKey()))
            .findFirst()
            .orElseThrow(AssertionError::new)
            .getStateValue());
  }

  @Test
  public void testHandlerWaitsForOutermostSynchronizedInvokeToUnlock() {
    DefaultTableRuntimeStore store = newStore();
    AtomicInteger originalHandlerCalls = new AtomicInteger();
    AtomicInteger replacementHandlerCalls = new AtomicInteger();
    store.setRuntimeHandler(
        new NoOpTableRuntimeHandler() {
          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, TableConfiguration originalConfig) {
            originalHandlerCalls.incrementAndGet();
          }
        });

    store.synchronizedInvoke(
        () -> {
          store.synchronizedInvoke(
              () -> {
                store.begin().updateTableConfig(config -> config.put("key", "conf")).commit();
                Assert.assertEquals(0, originalHandlerCalls.get());
              });
          Assert.assertEquals(0, originalHandlerCalls.get());
          store.setRuntimeHandler(
              new NoOpTableRuntimeHandler() {
                @Override
                public void handleTableChanged(
                    TableRuntime tableRuntime, TableConfiguration originalConfig) {
                  replacementHandlerCalls.incrementAndGet();
                }
              });
        });

    Assert.assertEquals(1, originalHandlerCalls.get());
    Assert.assertEquals(0, replacementHandlerCalls.get());
    Assert.assertEquals("conf", store.getTableConfig().get("key"));
    Assert.assertEquals(
        "conf", persistence.runtime(tableIdentifier.getId()).getTableConfig().get("key"));
  }

  @Test
  public void testDeferredHandlerRemainsSynchronousAndPreservesOrder() {
    DefaultTableRuntimeStore store = newStore();
    List<String> callbackOrder = new ArrayList<>();
    store.setRuntimeHandler(
        new TableRuntimeHandler() {
          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, OptimizingStatus originalStatus) {
            callbackOrder.add("status");
          }

          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, TableConfiguration originalConfig) {
            callbackOrder.add("config");
          }
        });

    store.synchronizedInvoke(
        () -> {
          store
              .begin()
              .updateStatusCode(ignored -> OptimizingStatus.PENDING.getCode())
              .updateTableConfig(config -> config.put("key", "conf"))
              .commit();
          Assert.assertTrue(callbackOrder.isEmpty());
        });

    Assert.assertEquals(Arrays.asList("status", "config"), callbackOrder);
  }

  @Test
  public void testDeferredHandlerBreaksTableAndProcessLockCycle() throws Exception {
    DefaultTableRuntimeStore store = newStore();
    // Simulates TableOptimizingProcess.lock; production code must not replace state transitions
    // with tryLock. The bounded acquisition below only makes the old ABBA topology safe to test.
    ReentrantLock processLock = new ReentrantLock();
    CountDownLatch processLockHeld = new CountDownLatch(1);
    CountDownLatch allowProcessTableRequest = new CountDownLatch(1);
    CountDownLatch processRequestingTable = new CountDownLatch(1);
    AtomicBoolean handlerAcquiredProcessLock = new AtomicBoolean();
    store.setRuntimeHandler(
        new NoOpTableRuntimeHandler() {
          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, TableConfiguration originalConfig) {
            allowProcessTableRequest.countDown();
            await(processRequestingTable);
            boolean acquired = tryLock(processLock);
            handlerAcquiredProcessLock.set(acquired);
            if (acquired) {
              processLock.unlock();
            }
          }
        });

    ExecutorService executor = Executors.newFixedThreadPool(2);
    try {
      Future<?> processFuture =
          executor.submit(
              () -> {
                processLock.lock();
                try {
                  processLockHeld.countDown();
                  await(allowProcessTableRequest);
                  processRequestingTable.countDown();
                  store.synchronizedInvoke(() -> {});
                } finally {
                  processLock.unlock();
                }
              });
      Assert.assertTrue(processLockHeld.await(5, TimeUnit.SECONDS));

      Future<?> refreshFuture =
          executor.submit(
              () ->
                  store.synchronizedInvoke(
                      () ->
                          store
                              .begin()
                              .updateTableConfig(config -> config.put("key", "conf"))
                              .commit()));

      refreshFuture.get(10, TimeUnit.SECONDS);
      processFuture.get(10, TimeUnit.SECONDS);
      Assert.assertTrue(handlerAcquiredProcessLock.get());
    } finally {
      executor.shutdownNow();
      Assert.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
    }
  }

  @Test
  public void testCommittedHandlerStillRunsWhenOuterActionFails() {
    DefaultTableRuntimeStore store = newStore();
    AtomicInteger handlerCalls = new AtomicInteger();
    store.setRuntimeHandler(
        new NoOpTableRuntimeHandler() {
          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, TableConfiguration originalConfig) {
            handlerCalls.incrementAndGet();
          }
        });
    RuntimeException outerFailure = new RuntimeException("outer failure");

    RuntimeException actual =
        Assert.assertThrows(
            RuntimeException.class,
            () ->
                store.synchronizedInvoke(
                    () -> {
                      store.begin().updateTableConfig(config -> config.put("key", "conf")).commit();
                      throw outerFailure;
                    }));

    Assert.assertSame(outerFailure, actual);
    Assert.assertEquals(1, handlerCalls.get());
    store.synchronizedInvoke(() -> {});
    Assert.assertEquals(1, handlerCalls.get());
  }

  @Test
  public void testDeferredHandlerSupportsReentrantOperation() {
    DefaultTableRuntimeStore store = newStore();
    List<String> callbackOrder = new ArrayList<>();
    store.setRuntimeHandler(
        new TableRuntimeHandler() {
          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, OptimizingStatus originalStatus) {
            callbackOrder.add("status");
          }

          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, TableConfiguration originalConfig) {
            callbackOrder.add("config-start");
            store.synchronizedInvoke(
                () ->
                    store
                        .begin()
                        .updateStatusCode(ignored -> OptimizingStatus.PENDING.getCode())
                        .commit());
            callbackOrder.add("config-end");
          }
        });

    store.synchronizedInvoke(
        () -> store.begin().updateTableConfig(config -> config.put("key", "conf")).commit());

    Assert.assertEquals(Arrays.asList("config-start", "status", "config-end"), callbackOrder);
  }

  @Test
  public void testOuterFailureRemainsPrimaryWhenDeferredHandlerFails() {
    DefaultTableRuntimeStore store = newStore();
    RuntimeException callbackFailure = new RuntimeException("callback failure");
    RuntimeException outerFailure = new RuntimeException("outer failure");
    store.setRuntimeHandler(
        new NoOpTableRuntimeHandler() {
          @Override
          public void handleTableChanged(
              TableRuntime tableRuntime, TableConfiguration originalConfig) {
            throw callbackFailure;
          }
        });

    RuntimeException actual =
        Assert.assertThrows(
            RuntimeException.class,
            () ->
                store.synchronizedInvoke(
                    () -> {
                      store.begin().updateTableConfig(config -> config.put("key", "conf")).commit();
                      throw outerFailure;
                    }));

    Assert.assertSame(outerFailure, actual);
    Assert.assertArrayEquals(new Throwable[] {callbackFailure}, actual.getSuppressed());
    store.setRuntimeHandler(new NoOpTableRuntimeHandler());
    store.synchronizedInvoke(() -> {});
  }

  private DefaultTableRuntimeStore newStore() {
    DefaultTableRuntimeStore store =
        new DefaultTableRuntimeStore(tableIdentifier, meta, requiredKeys, Collections.emptyList());
    store.setTableRuntime(Mockito.mock(TableRuntime.class));
    return store;
  }

  private static void await(CountDownLatch latch) {
    try {
      Assert.assertTrue(latch.await(5, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static boolean tryLock(ReentrantLock lock) {
    try {
      return lock.tryLock(5, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new AssertionError(e);
    }
  }

  private static class NoOpTableRuntimeHandler implements TableRuntimeHandler {
    @Override
    public void handleTableChanged(TableRuntime tableRuntime, OptimizingStatus originalStatus) {}

    @Override
    public void handleTableChanged(TableRuntime tableRuntime, TableConfiguration originalConfig) {}
  }

  class Persistence extends PersistentBase {
    void transaction(Runnable operation) {
      doAsTransaction(operation);
    }

    public void persistTableRuntimeMeta(ServerTableIdentifier identifier, TableRuntimeMeta meta) {
      doAs(TableMetaMapper.class, m -> m.insertTable(identifier));
      meta.setTableId(identifier.getId());
      doAs(TableRuntimeMapper.class, m -> m.insertRuntime(meta));
    }

    public void insertState(long tableId, String key, String value) {
      doAs(TableRuntimeMapper.class, m -> m.saveState(tableId, key, value));
    }

    public List<TableRuntimeState> allState(long tableId) {
      return getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates).stream()
          .filter(s -> s.getTableId() == tableId)
          .collect(Collectors.toList());
    }

    public TableRuntimeMeta runtime(long tableId) {
      return getAs(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(tableId));
    }

    public void clean(long tableId) {
      doAs(TableRuntimeMapper.class, m -> m.removeAllTableStates(tableId));
      doAs(TableMetaMapper.class, m -> m.deleteTableIdById(tableId));
      doAs(TableRuntimeMapper.class, m -> m.deleteRuntime(tableId));
    }
  }
}
