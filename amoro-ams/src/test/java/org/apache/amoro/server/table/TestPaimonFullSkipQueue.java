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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableSnapshot;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.DomainVersionedSnapshot;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.exception.OptimizingCommitSkippedException;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionTask;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableRuntimeOptimizingState;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.optimizing.OptimizingOwnership;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.table.TableProperties;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.ibatis.session.SqlSession;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.stubbing.Answer;

import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

class TestPaimonFullSkipQueue extends PersistentBase {
  private static final AtomicLong IDS = new AtomicLong(900000);
  private static final String TOKEN = "skip-token";
  private ServerTableIdentifier id;
  private String groupName;
  private long processId;
  private DefaultTableRuntimeStore store;
  private DefaultTableRuntime runtime;
  private PaimonTable amoroTable;
  private FileStoreTable nativePaimonTable;
  private SnapshotManager snapshotManager;
  private OptimizingControlPlaneRuntime controlPlane;
  private OptimizingGroupCoordinator group;
  private FormatLifecyclePlugin lifecyclePlugin;
  private final List<OptimizingTask> assignedTasks = new ArrayList<>();
  private final Map<OptimizingTaskId, Integer> assignedThreads = new HashMap<>();
  private final AtomicInteger commits = new AtomicInteger();
  private final AtomicBoolean owned = new AtomicBoolean(true);
  private final AtomicBoolean eligible = new AtomicBoolean(true);
  private final AtomicReference<Answer<Object>> completionWrite = new AtomicReference<>();
  private final AtomicReference<OptimizingOwnership> recoveryOwnership =
      new AtomicReference<>(OptimizingOwnership.OWNED);
  private volatile boolean throwUncertainAfterCommit;
  private volatile boolean pauseOnCreateCommitter;
  private volatile CountDownLatch pauseBeforeCommit;
  private volatile CountDownLatch commitReached;
  private volatile CountDownLatch commitExited;

  private interface DualDomainSnapshot extends TableSnapshot, DomainVersionedSnapshot {}

  private static List<org.apache.amoro.table.StateKey<?>> requiredStates() {
    List<org.apache.amoro.table.StateKey<?>> keys =
        new ArrayList<>(DefaultTableRuntime.REQUIRED_STATES);
    keys.add(DefaultTableRuntime.DEFAULT_PENDING_INPUT_KEY);
    return keys;
  }

  @BeforeAll
  static void database() {
    FullSkipTestDatabase.initialize();
  }

  private void prepare(boolean successfulCommit) throws Exception {
    prepare(successfulCommit, true);
  }

  private void prepare(boolean successfulCommit, boolean completeTasks) throws Exception {
    prepare(successfulCommit, completeTasks, true);
  }

  private void prepare(boolean successfulCommit, boolean completeTasks, boolean allowAutoCommit)
      throws Exception {
    prepare(successfulCommit, completeTasks, allowAutoCommit, Collections.emptyMap());
  }

  private void prepare(
      boolean successfulCommit,
      boolean completeTasks,
      boolean allowAutoCommit,
      Map<String, String> extraConfig)
      throws Exception {
    prepare(successfulCommit, completeTasks, allowAutoCommit, extraConfig, OptimizingType.FULL);
  }

  private void prepare(
      boolean successfulCommit,
      boolean completeTasks,
      boolean allowAutoCommit,
      Map<String, String> extraConfig,
      OptimizingType optimizingType)
      throws Exception {
    processId = IDS.incrementAndGet();
    groupName = "skip-queue-" + processId;
    id = ServerTableIdentifier.of("skipqueue", "db", "t" + processId, TableFormat.PAIMON);
    doAs(TableMetaMapper.class, m -> m.insertTable(id));
    TableRuntimeMeta meta = new TableRuntimeMeta();
    meta.setTableId(id.getId());
    meta.setGroupName(groupName);
    meta.setStatusCode(OptimizingStatus.IDLE.getCode());
    Map<String, String> initialConfig = new HashMap<>();
    initialConfig.put(TableProperties.SELF_OPTIMIZING_MIN_PLAN_INTERVAL, "0");
    // These cases hold two task attempts concurrently on the same table.
    initialConfig.put(TableProperties.SELF_OPTIMIZING_QUOTA, "2");
    initialConfig.putAll(extraConfig);
    meta.setTableConfig(initialConfig);
    doAs(TableRuntimeMapper.class, m -> m.insertRuntime(meta));
    store = new DefaultTableRuntimeStore(id, meta, requiredStates(), Collections.emptyList());
    store
        .begin()
        .updateState(
            DefaultTableRuntime.OPTIMIZING_STATE_KEY,
            s -> {
              s.setCurrentSnapshotId(10);
              s.setCurrentChangeSnapshotId(6);
              s.setLastOptimizedSnapshotId(7);
              s.setLastOptimizedChangeSnapshotId(6);
              s.setLastFullOptimizingTime(30);
              return s;
            })
        .commit();

    snapshotManager = mock(SnapshotManager.class);
    nativePaimonTable = mock(FileStoreTable.class);
    when(nativePaimonTable.snapshotManager()).thenReturn(snapshotManager);
    amoroTable = mock(PaimonTable.class);
    when(amoroTable.id()).thenReturn(id.getIdentifier());
    when(amoroTable.format()).thenReturn(TableFormat.PAIMON);
    when(amoroTable.originalTable()).thenReturn(nativePaimonTable);
    Map<String, Long> snapshotDomains = new LinkedHashMap<>();
    snapshotDomains.put(TableVersionStamp.BASE_DOMAIN, 10L);
    snapshotDomains.put(TableVersionStamp.CHANGE_DOMAIN, 6L);
    DualDomainSnapshot snapshot = mock(DualDomainSnapshot.class);
    when(snapshot.id()).thenReturn("10");
    when(snapshot.commitTime()).thenReturn(30L);
    when(snapshot.domainVersions()).thenReturn(Collections.unmodifiableMap(snapshotDomains));
    when(amoroTable.currentSnapshot()).thenReturn(snapshot);
    when(amoroTable.evaluatePendingInput(any(), org.mockito.ArgumentMatchers.anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(null, true, null)));
    stubSnapshotPublished(false);

    runtime = spy(new DefaultTableRuntime(store, () -> amoroTable));
    doReturn(runtime).when(runtime).refresh(any());
    Answer<Object> completionInterceptor =
        call -> {
          Answer<Object> write = completionWrite.get();
          return write == null ? call.callRealMethod() : write.answer(call);
        };
    doAnswer(completionInterceptor)
        .when(runtime)
        .persistManagedCompletion(
            any(), anyLong(), any(), anyLong(), anyLong(), anyLong(), anyBoolean(), anyLong());
    doAnswer(completionInterceptor)
        .when(runtime)
        .persistManagedCompletion(
            any(),
            anyLong(),
            any(),
            any(),
            anyLong(),
            anyLong(),
            anyLong(),
            anyBoolean(),
            anyLong());

    List<PaimonPrimaryKeyCompactionTask> tasks = new ArrayList<>();
    for (int i = 0; i < 2; i++) {
      PaimonPrimaryKeyCompactionInput input =
          new PaimonPrimaryKeyCompactionInput(
              null, Collections.emptyList(), optimizingType, true, 10L, "user", processId);
      tasks.add(new PaimonPrimaryKeyCompactionTask(id.getId(), "p=" + i, input, new HashMap<>()));
    }
    tasks.forEach(
        task ->
            task.ensureExecutorFactoryImpl(
                org.apache.amoro.formats.paimon.optimizing.primary
                    .PaimonPrimaryKeyCompactionExecutorFactory.class
                    .getName()));
    PaimonFormatLifecyclePlugin rawPlugin = new PaimonFormatLifecyclePlugin();
    Map<String, String> pluginProps = new HashMap<>();
    pluginProps.put("optimizing.enabled", "true");
    pluginProps.put("sync-table-meta.enabled", "false");
    pluginProps.put("expire-snapshots.enabled", "false");
    pluginProps.put("clean-orphans.enabled", "false");
    rawPlugin.open(pluginProps);
    FormatLifecyclePlugin plugin = spy(rawPlugin);
    lifecyclePlugin = plugin;
    doAnswer(ignored -> eligible.get()).when(plugin).isOptimizingEligible(any());
    doAnswer(ignored -> eligible.get()).when(plugin).isActionEnabled(any(), any());
    doAnswer(invocation -> invocation.getArgument(1) == OptimizingType.FULL)
        .when(plugin)
        .supportsReplanOnRecovery(any(), any());
    doAnswer(invocation -> invocation.getArgument(0) == OptimizingType.FULL)
        .when(plugin)
        .supportsReplanOnRecovery(any());
    doAnswer(
            invocation -> {
              ActionPlanContext context = invocation.getArgument(0);
              TableVersionStamp pin =
                  context.getExpectedPinnedVersion().isEmpty()
                      ? TableVersionStamp.of(snapshotDomains, TableVersionStamp.UNKNOWN_ORDER, null)
                      : context.getExpectedPinnedVersion();
              return TableActionPlan.optimizerTasks(
                  context.getDescriptor(),
                  pin,
                  processId,
                  true,
                  tasks,
                  Collections.emptyMap(),
                  Collections.emptyMap(),
                  runtime.getOptimizingConfig().getMaxExecuteRetryCount(),
                  optimizingType);
            })
        .when(plugin)
        .plan(any());
    doAnswer(
            ignored -> {
              if (pauseOnCreateCommitter) {
                try {
                  CountDownLatch reached = commitReached;
                  if (reached != null) {
                    reached.countDown();
                  }
                  CountDownLatch gate = pauseBeforeCommit;
                  if (gate != null) {
                    gate.await(10, TimeUnit.SECONDS);
                  }
                } catch (InterruptedException interrupted) {
                  Thread.currentThread().interrupt();
                } finally {
                  CountDownLatch exited = commitExited;
                  if (exited != null) {
                    exited.countDown();
                  }
                }
              }
              return Optional.of(
                  new TableOptimizingCommitter() {
                    @Override
                    public void commit() throws OptimizingCommitException {
                      commit(CommitMode.NORMAL);
                    }

                    @Override
                    public void commit(CommitMode mode) throws OptimizingCommitException {
                      try {
                        if (!pauseOnCreateCommitter) {
                          CountDownLatch reached = commitReached;
                          if (reached != null) {
                            reached.countDown();
                          }
                          CountDownLatch gate = pauseBeforeCommit;
                          if (gate != null) {
                            try {
                              gate.await(10, TimeUnit.SECONDS);
                            } catch (InterruptedException interrupted) {
                              Thread.currentThread().interrupt();
                              throw new OptimizingCommitException("interrupted", interrupted);
                            }
                          }
                        }
                        commits.incrementAndGet();
                        if (!successfulCommit) {
                          throw new OptimizingCommitSkippedException(
                              OptimizingCommitSkippedException.Reason.STALE_FULL, "stale");
                        }
                        if (throwUncertainAfterCommit) {
                          throw new OptimizingCommitException("commit response lost", true);
                        }
                        stubSnapshotPublished(true);
                      } finally {
                        if (!pauseOnCreateCommitter) {
                          CountDownLatch exited = commitExited;
                          if (exited != null) {
                            exited.countDown();
                          }
                        }
                      }
                    }
                  });
            })
        .when(plugin)
        .createCommitter(any());

    if (!allowAutoCommit) {
      pauseBeforeCommit = new CountDownLatch(1);
      commitReached = new CountDownLatch(1);
      commitExited = new CountDownLatch(1);
    } else {
      pauseBeforeCommit = null;
      commitReached = null;
      commitExited = null;
    }

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.PAIMON, plugin),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            groupName, new OptimizingGroupCoordinator.Config(1, 2, 1, 1, false, null));
    controlPlane.attach(runtime, group);
    runtime.requestManagedEvaluation();

    assignedTasks.clear();
    assignedThreads.clear();
    for (int i = 0; i < tasks.size(); i++) {
      int threadId = completeTasks ? 1 : i + 1;
      OptimizingTask task = pollUntilTask(group, groupName, threadId);
      assertTrue(ack(group, TOKEN, threadId, task.getTaskId(), attemptId(task)));
      assignedTasks.add(task);
      assignedThreads.put(task.getTaskId(), threadId);
      if (completeTasks) {
        assertTrue(
            group.completeTask(
                TOKEN,
                new OptimizingTaskResult(task.getTaskId(), threadId)
                    .setTaskOutput(
                        SerializationUtil.simpleSerialize(
                            PaimonPrimaryKeyCompactionOutput.staleFull()))));
      }
    }
    if (completeTasks) {
      await(() -> runtime.getOptimizingStatus() == OptimizingStatus.COMMITTING);
    } else {
      OptimizingStatus expectedStatus =
          optimizingType == OptimizingType.MINOR
              ? OptimizingStatus.MINOR_OPTIMIZING
              : OptimizingStatus.FULL_OPTIMIZING;
      assertEquals(expectedStatus, runtime.getOptimizingStatus());
    }
  }

  private void stubSnapshotPublished(boolean published) {
    Snapshot latest = mock(Snapshot.class);
    when(snapshotManager.earliestSnapshotId()).thenReturn(1L);
    when(snapshotManager.latestSnapshot()).thenReturn(latest);
    if (published) {
      when(latest.id()).thenReturn(11L);
      when(latest.commitUser()).thenReturn("user");
      when(latest.commitIdentifier()).thenReturn(processId);
      when(latest.commitKind()).thenReturn(Snapshot.CommitKind.COMPACT);
    } else {
      when(latest.id()).thenReturn(10L);
      when(latest.commitUser()).thenReturn("other-user");
      when(latest.commitIdentifier()).thenReturn(1L);
      when(latest.commitKind()).thenReturn(Snapshot.CommitKind.APPEND);
    }
  }

  @AfterEach
  void clean() throws Exception {
    throwUncertainAfterCommit = false;
    pauseOnCreateCommitter = false;
    if (pauseBeforeCommit != null) {
      pauseBeforeCommit.countDown();
    }
    if (controlPlane != null) {
      controlPlane.close();
    }
    if (id != null) {
      doAs(
          OptimizingProcessMapper.class,
          m -> m.deleteTaskRuntimesBefore(id.getId(), Long.MAX_VALUE));
      doAs(
          OptimizingProcessMapper.class,
          m -> m.deleteProcessStateBefore(id.getId(), Long.MAX_VALUE));
      doAs(TableProcessMapper.class, m -> m.deleteBefore(id.getId(), Long.MAX_VALUE));
      doAs(TableRuntimeMapper.class, m -> m.removeAllTableStates(id.getId()));
      doAs(TableRuntimeMapper.class, m -> m.deleteRuntime(id.getId()));
      doAs(TableMetaMapper.class, m -> m.deleteTableIdById(id.getId()));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void terminalFailureBeforeOrAfterWritesRetriesWithoutRecommitting(boolean afterWrites)
      throws Exception {
    prepare(false, false);
    AtomicBoolean failOnce = new AtomicBoolean(true);
    AtomicInteger persistAttempts = new AtomicInteger();
    completionWrite.set(
        call -> {
          persistAttempts.incrementAndGet();
          if (!afterWrites && failOnce.getAndSet(false)) {
            throw new PersistenceException("before terminal writes");
          }
          Object result = call.callRealMethod();
          if (afterWrites && failOnce.getAndSet(false)) {
            throw new PersistenceException("after terminal writes before commit");
          }
          return result;
        });

    store
        .begin()
        .updateTableConfig(
            config -> {
              config.put("self-optimizing.full.skip-retry.initial-delay-ms", "60000");
              config.put("self-optimizing.full.skip-retry.max-delay-ms", "120000");
            })
        .commit();

    completeAllAssigned();
    await(
        () ->
            persistAttempts.get() >= 2
                && runtime.getProcessId() == 0L
                && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

    assertEquals(1, commits.get());
    assertEquals(0L, runtime.getProcessId());
    assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
    assertNull(runtime.getOptimizingProcess());
    TableProcessMeta persisted = getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId));
    assertTrue(FullCompactionCompletion.isSkipped(persisted));
    TableRuntimeOptimizingState state = store.getState(DefaultTableRuntime.OPTIMIZING_STATE_KEY);
    assertEquals(1, state.getFullStaleSkipCount());
    assertEquals(7L, state.getLastOptimizedSnapshotId());
    assertEquals(6L, state.getLastOptimizedChangeSnapshotId());
    assertEquals(30L, state.getLastFullOptimizingTime());
    assertTrue(state.getFullRetryNotBefore() > System.currentTimeMillis());
  }

  @Test
  void takeoverCommitsCompletedFullWithAnEmptyReceipt() throws Exception {
    pauseOnCreateCommitter = true;
    try {
      prepare(false, true, false);
      assertTrue(commitReached.await(10, TimeUnit.SECONDS));
      controlPlane.detach(runtime);
      pauseBeforeCommit.countDown();
      assertTrue(commitExited.await(10, TimeUnit.SECONDS));
    } finally {
      pauseOnCreateCommitter = false;
    }
    controlPlane.close();
    assertEquals(0, commits.get());
    assertNull(runtime.getOptimizingProcess());
    assertEquals(
        ProcessStatus.RUNNING,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.PAIMON, lifecyclePlugin),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            groupName, new OptimizingGroupCoordinator.Config(1, 2, 1, 1, false, null));
    controlPlane.attachAndRecover(runtime, group);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

    assertEquals(1, commits.get());
    assertEquals(
        1L, store.getState(DefaultTableRuntime.OPTIMIZING_STATE_KEY).getFullStaleSkipCount());
    assertEquals(30L, runtime.getLastFullOptimizingTime());
    assertEquals(
        ProcessStatus.CLOSED,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
    assertEquals(0L, runtime.getProcessId());
    assertNull(runtime.getOptimizingProcess());
  }

  @Test
  void detachClearsPendingRecoveryAndRejectsRetainedCommitReference() throws Exception {
    prepare(false, true, false);
    assertTrue(commitReached.await(10, TimeUnit.SECONDS));
    ManagedOptimizingProcess retained = group.process(processId);
    assertNotNull(retained);
    controlPlane.detach(runtime);
    pauseBeforeCommit.countDown();
    assertTrue(retained.isDetached());
    assertNull(runtime.getOptimizingProcess());
    assertFalse(
        retained.complete(
            TOKEN,
            new OptimizingTaskResult(assignedTasks.get(0).getTaskId(), 1),
            System.currentTimeMillis(),
            0));
    assertFalse(retained.requestCancel());
  }

  @Test
  void replacementRuntimeOwnsRecoveryWithoutOldObject() throws Exception {
    prepare(true, false);
    completionWrite.set(
        call -> {
          throw new PersistenceException("old runtime unavailable");
        });

    completeAllAssigned();
    await(() -> commits.get() == 1);
    controlPlane.close();

    TableRuntimeMeta meta = getAs(TableRuntimeMapper.class, m -> m.selectRuntime(id.getId()));
    DefaultTableRuntimeStore replacementStore =
        new DefaultTableRuntimeStore(
            id,
            meta,
            requiredStates(),
            getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates).stream()
                .filter(state -> state.getTableId() == id.getId())
                .collect(Collectors.toList()));
    DefaultTableRuntime replacement =
        spy(new DefaultTableRuntime(replacementStore, () -> amoroTable));
    doReturn(replacement).when(replacement).refresh(any());

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.PAIMON, lifecyclePlugin),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            groupName, new OptimizingGroupCoordinator.Config(1, 2, 1, 1, false, null));
    controlPlane.attachAndRecover(replacement, group);
    await(
        () ->
            replacement.getProcessId() == 0L
                && replacement.getOptimizingStatus() == OptimizingStatus.IDLE);

    assertEquals(0L, replacement.getProcessId());
    assertEquals(OptimizingStatus.IDLE, replacement.getOptimizingStatus());
    assertEquals(1, commits.get());
    assertNull(replacement.getOptimizingProcess());
    assertEquals(
        ProcessStatus.SUCCESS,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
  }

  @Test
  void ownershipGainReconcilesPublishedCommitWithoutDispatchOrRepublish() throws Exception {
    prepare(true, true, false);
    assertTrue(commitReached.await(10, TimeUnit.SECONDS));
    controlPlane.detach(runtime);
    pauseBeforeCommit.countDown();
    assertTrue(commitExited.await(10, TimeUnit.SECONDS));
    controlPlane.close();
    assertEquals(
        ProcessStatus.RUNNING,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.PAIMON, lifecyclePlugin),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            groupName, new OptimizingGroupCoordinator.Config(1, 2, 1, 1, false, null));
    controlPlane.attachAndRecover(runtime, group);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);

    assertEquals(0L, runtime.getProcessId());
    assertNull(runtime.getOptimizingProcess());
    assertEquals(1, commits.get());
    assertNull(group.pollTask(Collections.singleton(CapabilityTag.CPU_GENERAL), TOKEN, 1, 0L));
    assertEquals(10L, runtime.getLastOptimizedSnapshotId());
  }

  @Test
  void fullTaskFailureClosesAfterTaskTransactionCommits() throws Exception {
    prepare(false, false);
    store
        .begin()
        .updateTableConfig(
            config -> {
              config.put(TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER, "0");
              config.put(TableProperties.SELF_OPTIMIZING_ALLOW_PARTIAL_COMMIT, "false");
            })
        .commit();
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(assignedTasks.get(0).getTaskId(), 1)
                .setErrorMessage("executor failed")));
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(
        ProcessStatus.FAILED,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
    assertEquals(0, commits.get());
  }

  @Test
  void fullWithoutSuccessfulTasksClosesWithoutBuildingCommitter() throws Exception {
    Map<String, String> config = new HashMap<>();
    config.put(TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER, "0");
    config.put(TableProperties.SELF_OPTIMIZING_ALLOW_PARTIAL_COMMIT, "true");
    prepare(false, false, true, config);
    OptimizingTask first = assignedTasks.get(0);
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(first.getTaskId(), threadIdFor(first))
                .setErrorMessage("executor failed")));
    // FULL forbids partial commit (replanOnRecovery=true), so failing task 0 immediately cancels
    // task 1 and transitions the process to FAILED without building a committer.
    OptimizingTask second = assignedTasks.get(1);
    assertFalse(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(second.getTaskId(), threadIdFor(second))
                .setErrorMessage("executor failed")));
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(
        ProcessStatus.FAILED,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
    assertEquals(0, commits.get());
    verify(lifecyclePlugin, never()).createCommitter(any());
  }

  @Test
  void partialCommitWithRevokedEligibilityClosesOutsideTaskTransaction() throws Exception {
    Map<String, String> config = new HashMap<>();
    config.put(TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER, "0");
    config.put(TableProperties.SELF_OPTIMIZING_ALLOW_PARTIAL_COMMIT, "true");
    prepare(false, false, true, config, OptimizingType.MINOR);
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(
                    assignedTasks.get(0).getTaskId(), threadIdFor(assignedTasks.get(0)))
                .setTaskOutput(
                    SerializationUtil.simpleSerialize(
                        PaimonPrimaryKeyCompactionOutput.staleFull()))));
    eligible.set(false);
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(
                    assignedTasks.get(1).getTaskId(), threadIdFor(assignedTasks.get(1)))
                .setErrorMessage("executor failed")));
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(
        ProcessStatus.CLOSED,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
    assertEquals(0, commits.get());
  }

  @Test
  void retainedRpcAndCallbackCannotChangeDetachedProcess() throws Exception {
    prepare(true, true, false);
    assertTrue(commitReached.await(10, TimeUnit.SECONDS));
    ManagedOptimizingProcess old = group.process(processId);
    assertNotNull(old);
    controlPlane.detach(runtime);
    pauseBeforeCommit.countDown();
    controlPlane.close();

    assertTrue(old.isDetached());
    assertFalse(
        old.complete(
            TOKEN,
            new OptimizingTaskResult(assignedTasks.get(0).getTaskId(), 1)
                .setErrorMessage("late failure"),
            System.currentTimeMillis(),
            0));

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.PAIMON, lifecyclePlugin),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            groupName, new OptimizingGroupCoordinator.Config(1, 2, 1, 1, false, null));
    controlPlane.attachAndRecover(runtime, group);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(
        ProcessStatus.SUCCESS,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
    assertEquals(0L, runtime.getProcessId());
    assertEquals(1, commits.get());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void ownershipLossDropsRecoveryButUnknownKeepsIt(boolean lost) throws Exception {
    prepare(true, false);
    AtomicInteger persistCalls = new AtomicInteger();
    completionWrite.set(
        call -> {
          persistCalls.incrementAndGet();
          throw new PersistenceException("old owner cannot finish");
        });

    completeAllAssigned();
    await(() -> persistCalls.get() == 1);
    controlPlane.close();
    completionWrite.set(null);

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.PAIMON, lifecyclePlugin),
            name -> null,
            null,
            null,
            new TaskTimeoutReaper(60_000L, 60_000L),
            ignored -> recoveryOwnership.get(),
            ignored -> true);
    group =
        controlPlane.createGroup(
            groupName, new OptimizingGroupCoordinator.Config(1, 2, 1, 1, false, null));

    if (lost) {
      recoveryOwnership.set(OptimizingOwnership.NOT_OWNED);
      controlPlane.attachAndRecover(runtime, group);
      assertEquals(0L, runtime.getOptimizingProcess() == null ? 0L : 1L);
      assertEquals(1, persistCalls.get());
      assertEquals(processId, runtime.getProcessId());
      return;
    }

    recoveryOwnership.set(OptimizingOwnership.UNKNOWN);
    controlPlane.attachAndRecover(runtime, group);
    assertEquals(processId, runtime.getProcessId());
    recoveryOwnership.set(OptimizingOwnership.OWNED);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(1, commits.get());
  }

  @Test
  void configRefreshReplansDetachedFullWithoutLoadingRunnableTasks() throws Exception {
    prepare(false, false);
    controlPlane.detach(runtime);
    controlPlane.close();

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.PAIMON, lifecyclePlugin),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            groupName, new OptimizingGroupCoordinator.Config(1, 2, 1, 1, false, null));
    controlPlane.attachAndRecover(runtime, group);
    controlPlane.refreshConfiguration(runtime);
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertNull(runtime.getOptimizingProcess());
    assertEquals(
        ProcessStatus.CLOSED,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
    assertNull(group.pollTask(Collections.singleton(CapabilityTag.CPU_GENERAL), TOKEN, 1, 0L));
    assertEquals(0, commits.get());
  }

  @Test
  void releaseCompletesAttachedSkipMissingFromQueue() throws Exception {
    prepare(false, false);
    AtomicBoolean fail = new AtomicBoolean(true);
    completionWrite.set(
        call -> {
          if (fail.getAndSet(false)) {
            throw new PersistenceException("before DB");
          }
          return call.callRealMethod();
        });

    completeAllAssigned();
    await(
        () ->
            !fail.get()
                && runtime.getProcessId() == 0L
                && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    assertEquals(0L, runtime.getProcessId());
    assertNull(runtime.getOptimizingProcess());
    assertEquals(1, commits.get());
  }

  @Test
  void successfulFullResetsRetryButKeepsLastSkipIdentity() throws Exception {
    prepare(true, false);
    store
        .begin()
        .updateState(
            DefaultTableRuntime.OPTIMIZING_STATE_KEY,
            s -> {
              s.setFullStaleSkipCount(3);
              s.setFullRetryNotBefore(Long.MAX_VALUE);
              s.setLastFullStaleProcessId(123);
              return s;
            })
        .commit();
    completeAllAssigned();
    await(
        () ->
            runtime.getProcessId() == 0L && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
    TableRuntimeOptimizingState state = store.getState(DefaultTableRuntime.OPTIMIZING_STATE_KEY);
    assertEquals(0L, state.getFullStaleSkipCount());
    assertEquals(0L, state.getFullRetryNotBefore());
    assertEquals(123L, state.getLastFullStaleProcessId());
    assertEquals(10L, state.getLastOptimizedSnapshotId());
    assertEquals(
        ProcessStatus.SUCCESS,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
  }

  @Test
  void completeTaskRejectsMissingEmptyNullAndCorruptedOutputsAsFailedInsteadOfSuccess()
      throws Exception {
    prepare(false, false);
    store
        .begin()
        .updateTableConfig(
            config -> config.put(TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER, "10"))
        .commit();

    OptimizingTask first = assignedTasks.get(0);
    // 1. Missing taskOutput without errorMessage transitions to FAILED and retries cleanly.
    assertTrue(group.completeTask(TOKEN, new OptimizingTaskResult(first.getTaskId(), 1)));
    assertEquals(
        TaskRuntime.Status.PLANNED,
        getAs(
                OptimizingProcessMapper.class,
                m -> m.selectOptimizeTaskMeta(id.getId(), processId, first.getTaskId().getTaskId()))
            .getStatus());

    // 2. Empty taskOutput byte array transitions to FAILED.
    OptimizingTask emptyAttempt = pollUntilTask(group, groupName);
    assertTrue(ack(group, TOKEN, 1, emptyAttempt.getTaskId(), attemptId(emptyAttempt)));
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(emptyAttempt.getTaskId(), 1).setTaskOutput(new byte[0])));
    assertEquals(
        TaskRuntime.Status.PLANNED,
        getAs(
                OptimizingProcessMapper.class,
                m ->
                    m.selectOptimizeTaskMeta(
                        id.getId(), processId, emptyAttempt.getTaskId().getTaskId()))
            .getStatus());

    // 3. Corrupted serialized bytes transition to FAILED instead of throwing or persisting SUCCESS.
    OptimizingTask corruptAttempt = pollUntilTask(group, groupName);
    assertTrue(ack(group, TOKEN, 1, corruptAttempt.getTaskId(), attemptId(corruptAttempt)));
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(corruptAttempt.getTaskId(), 1)
                .setTaskOutput(new byte[] {1, 2, 3})));
    assertEquals(
        TaskRuntime.Status.PLANNED,
        getAs(
                OptimizingProcessMapper.class,
                m ->
                    m.selectOptimizeTaskMeta(
                        id.getId(), processId, corruptAttempt.getTaskId().getTaskId()))
            .getStatus());

    // 4. Incompatible serialized class transitions to FAILED instead of throwing
    // ClassCastException.
    OptimizingTask wrongClassAttempt = pollUntilTask(group, groupName);
    assertTrue(ack(group, TOKEN, 1, wrongClassAttempt.getTaskId(), attemptId(wrongClassAttempt)));
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(wrongClassAttempt.getTaskId(), 1)
                .setTaskOutput(SerializationUtil.simpleSerialize("wrong-output-type"))));
    assertEquals(
        TaskRuntime.Status.PLANNED,
        getAs(
                OptimizingProcessMapper.class,
                m ->
                    m.selectOptimizeTaskMeta(
                        id.getId(), processId, wrongClassAttempt.getTaskId().getTaskId()))
            .getStatus());

    // 5. Serialized null object transitions to FAILED.
    OptimizingTask nullObjectAttempt = pollUntilTask(group, groupName);
    assertTrue(ack(group, TOKEN, 1, nullObjectAttempt.getTaskId(), attemptId(nullObjectAttempt)));
    store
        .begin()
        .updateTableConfig(
            config -> config.put(TableProperties.SELF_OPTIMIZING_EXECUTE_RETRY_NUMBER, "0"))
        .commit();
    assertTrue(
        group.completeTask(
            TOKEN,
            new OptimizingTaskResult(nullObjectAttempt.getTaskId(), 1)
                .setTaskOutput(SerializationUtil.simpleSerialize(null))));
    String failReason =
        getAs(
                OptimizingProcessMapper.class,
                m ->
                    m.selectOptimizeTaskMeta(
                        id.getId(), processId, nullObjectAttempt.getTaskId().getTaskId()))
            .getFailReason();
    assertNotNull(failReason);
    assertTrue(failReason.contains("Task output could not be decoded"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void persistedCommittingFullWithMissingOutputKeepsUnknownUnlessPublished(boolean published)
      throws Exception {
    prepare(true, false);
    // Interrupt after Paimon commit (or simulated failure) leaving commit_receipt IN_FLIGHT.
    throwUncertainAfterCommit = true;
    completeAllAssigned();
    await(
        () ->
            commits.get() == 1
                && getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates).stream()
                    .anyMatch(
                        s ->
                            s.getTableId() == id.getId()
                                && s.getStateKey().equals(CommitReceiptStore.STATE_KEY)
                                && s.getStateValue().contains("IN_FLIGHT")));
    controlPlane.close();

    // Remove task rewrite_output BLOB and prove PaimonCommitPublicationProbe handles
    // reconciliation.
    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true);
        PreparedStatement ps =
            session
                .getConnection()
                .prepareStatement(
                    "UPDATE task_runtime SET rewrite_output = NULL WHERE process_id = ? AND task_id = 1")) {
      ps.setLong(1, processId);
      assertEquals(1, ps.executeUpdate());
    }
    throwUncertainAfterCommit = false;
    stubSnapshotPublished(published);

    controlPlane =
        new OptimizingControlPlaneRuntime(
            new Configurations(),
            Collections.singletonMap(TableFormat.PAIMON, lifecyclePlugin),
            ignored -> owned.get(),
            new TaskTimeoutReaper(60_000L, 60_000L));
    group =
        controlPlane.createGroup(
            groupName, new OptimizingGroupCoordinator.Config(1, 2, 1, 1, false, null));
    controlPlane.attachAndRecover(runtime, group);

    if (published) {
      await(
          () ->
              runtime.getProcessId() == 0L
                  && runtime.getOptimizingStatus() == OptimizingStatus.IDLE);
      assertEquals(0L, runtime.getProcessId());
      assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      assertEquals(
          ProcessStatus.SUCCESS,
          getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
      assertEquals(1, commits.get());
    } else {
      await(
          () ->
              getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates).stream()
                  .anyMatch(
                      s ->
                          s.getTableId() == id.getId()
                              && s.getStateKey()
                                  .equals(
                                      org.apache.amoro.server.controlplane.reconcile
                                          .TableTransitions.STATE_KEY)
                              && s.getStateValue().contains("RECONCILING_COMMIT")));
      assertEquals(processId, runtime.getProcessId());
      assertEquals(OptimizingStatus.COMMITTING, runtime.getOptimizingStatus());
      assertEquals(
          ProcessStatus.RUNNING,
          getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
    }
  }

  private void completeAllAssigned() {
    for (OptimizingTask task : assignedTasks) {
      assertTrue(
          group.completeTask(
              TOKEN,
              new OptimizingTaskResult(task.getTaskId(), threadIdFor(task))
                  .setTaskOutput(
                      SerializationUtil.simpleSerialize(
                          PaimonPrimaryKeyCompactionOutput.staleFull()))));
    }
  }

  private int threadIdFor(OptimizingTask task) {
    return assignedThreads.getOrDefault(task.getTaskId(), 1);
  }

  private static boolean ack(
      OptimizingGroupCoordinator group,
      String token,
      int threadId,
      OptimizingTaskId taskId,
      long attemptId) {
    ManagedOptimizingProcess process = group.process(taskId.getProcessId());
    return process != null && process.ack(taskId, token, threadId, attemptId);
  }

  private static OptimizingTask pollUntilTask(OptimizingGroupCoordinator group, String groupName)
      throws InterruptedException {
    return pollUntilTask(group, groupName, 1);
  }

  private static OptimizingTask pollUntilTask(
      OptimizingGroupCoordinator group, String groupName, int threadId)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
    while (System.currentTimeMillis() < deadline) {
      OptimizingTask task =
          group.pollTask(Collections.singleton(CapabilityTag.CPU_GENERAL), TOKEN, threadId, 0L);
      if (task != null) {
        return task;
      }
      Thread.sleep(20);
    }
    throw new AssertionError("Timed out waiting for FULL task");
  }

  private static long attemptId(OptimizingTask task) {
    return Long.parseLong(task.getProperties().getOrDefault(TaskProperties.TASK_ATTEMPT_ID, "1"));
  }

  private static void await(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
    while (System.currentTimeMillis() < deadline) {
      if (condition.getAsBoolean()) {
        return;
      }
      Thread.sleep(20);
    }
    assertTrue(condition.getAsBoolean(), "Condition did not converge within 30s");
  }
}
