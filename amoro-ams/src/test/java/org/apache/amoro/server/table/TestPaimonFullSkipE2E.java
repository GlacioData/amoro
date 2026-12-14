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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionConflictPolicy;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.exception.PersistenceException;
import org.apache.amoro.formats.paimon.PaimonCatalogFactory;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.controlplane.PaimonFormatLifecyclePlugin;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionExecutor;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionInput;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TableRuntimeOptimizingState;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.RecoverProcessFailedException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.server.controlplane.dispatch.TaskTimeoutReaper;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.OptimizingControlPlaneRuntime;
import org.apache.amoro.server.controlplane.optimizing.OptimizingGroupCoordinator;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.persistence.OptimizingPayloadCodec;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.SqlSessionFactoryProvider;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.TableRuntimeState;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableMetaMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.scheduler.inline.TableRuntimeRefreshExecutor;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableRuntimeFactory.TableRuntimeCreator;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.hadoop.conf.Configuration;
import org.apache.ibatis.session.SqlSession;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.sql.PreparedStatement;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

class TestPaimonFullSkipE2E extends PersistentBase {
  private static final String GROUP_NAME = "full-e2e";

  @BeforeAll
  static void database() {
    FullSkipTestDatabase.initialize();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void fullWithoutNewSnapshotAndStaleRetryCommitRealRows(boolean staleSkip, @TempDir Path warehouse)
      throws Exception {
    runFullScenario(staleSkip, false, 0, "none", warehouse);
  }

  @ParameterizedTest
  @CsvSource({
    "false,1,none",
    "true,1,none",
    "false,2,none",
    "true,2,none",
    "true,1,before",
    "true,1,after"
  })
  void snapshotReadFailureClosesAndRetriesFull(
      boolean changelog, int readFailures, String persistenceFailure, @TempDir Path warehouse)
      throws Exception {
    runFullScenario(true, changelog, readFailures, persistenceFailure, warehouse);
  }

  @ParameterizedTest
  @CsvSource({
    "MISSING,false,false",
    "CORRUPT,false,false",
    "WRONG_TYPE,false,true",
    "MISSING,true,false",
    "CORRUPT,true,true",
    "LEGACY,true,false"
  })
  void publishedFullRecoversWithoutReadableTaskOutput(
      PersistedOutput output,
      boolean deletionVectors,
      boolean retrySnapshotRead,
      @TempDir Path warehouse)
      throws Exception {
    runFullScenario(
        false, false, retrySnapshotRead ? 1 : 0, "none", warehouse, output, deletionVectors);
  }

  private void runFullScenario(
      boolean staleSkip,
      boolean changelog,
      int readFailures,
      String persistenceFailure,
      Path warehouse)
      throws Exception {
    runFullScenario(staleSkip, changelog, readFailures, persistenceFailure, warehouse, null, false);
  }

  private void runFullScenario(
      boolean staleSkip,
      boolean changelog,
      int readFailures,
      String persistenceFailure,
      Path warehouse,
      PersistedOutput persistedOutput,
      boolean deletionVectors)
      throws Exception {
    ServerTableIdentifier id =
        ServerTableIdentifier.of("full-e2e", "db", "table", TableFormat.PAIMON);
    OptimizingControlPlaneRuntime controlPlane = null;
    try (Catalog catalog =
        PaimonCatalogFactory.paimonCatalog(
            Collections.singletonMap("warehouse", warehouse.toUri().toString()),
            new Configuration())) {
      catalog.createDatabase("db", true);
      Identifier paimonId = Identifier.create("db", "table");
      Map<String, String> options = new HashMap<>();
      options.put("bucket", "1");
      options.put("deletion-vectors.enabled", Boolean.toString(deletionVectors));
      options.put("changelog-producer", changelog ? "full-compaction" : "none");
      options.put("write-only", "true");
      options.put("self-optimizing.enabled", "true");
      options.put("self-optimizing.group", GROUP_NAME);
      options.put("self-optimizing.minor.trigger.file-count", "99");
      if (persistedOutput != null) {
        options.put("self-optimizing.minor.trigger.interval", "600000");
      }
      // Isolate FULL retry deadlines from the independent minimum planning interval.
      options.put("self-optimizing.min-plan-interval", "0");
      options.put("self-optimizing.full.trigger.interval", "600000");
      options.put("paimon-optimizer.primary-key.partition-idle-time", "0s");
      options.put("num-sorted-run.compaction-trigger", "999");
      Schema.Builder schema =
          Schema.newBuilder()
              .column("id", DataTypes.INT())
              .column("value", DataTypes.INT())
              .primaryKey("id");
      options.forEach(schema::option);
      catalog.createTable(paimonId, schema.build(), true);
      FileStoreTable nativeTable = (FileStoreTable) catalog.getTable(paimonId);
      write(nativeTable, 1, 10);
      write(nativeTable, 2, 20);
      AtomicBoolean failSnapshotRead = new AtomicBoolean(false);
      AtomicInteger snapshotReadFailures = new AtomicInteger();
      FileStoreTable observedTable =
          (readFailures == 0 && persistedOutput == null)
              ? nativeTable
              : snapshotReadFailureTable(nativeTable, failSnapshotRead, snapshotReadFailures);
      TableIdentifier tableIdentifier = TableIdentifier.of("full-e2e", "db", "table");
      PaimonTable table = new PaimonTable(tableIdentifier, nativeTable);
      PaimonTable faultyTable = new PaimonTable(tableIdentifier, observedTable);
      // Fault injection applies to the AMS metadata read; faultyTable only fails when
      // failSnapshotRead is armed.
      Supplier<PaimonTable> tableLoader =
          () -> (readFailures > 0 || persistedOutput != null) ? faultyTable : table;
      doAs(TableMetaMapper.class, m -> m.insertTable(id));
      TableRuntimeMeta meta = new TableRuntimeMeta();
      meta.setTableId(id.getId());
      meta.setGroupName(GROUP_NAME);
      meta.setStatusCode(OptimizingStatus.IDLE.getCode());
      meta.setTableConfig(options);
      doAs(TableRuntimeMapper.class, m -> m.insertRuntime(meta));
      PaimonFormatLifecyclePlugin realPlugin = new PaimonFormatLifecyclePlugin();
      realPlugin.open(paimonOptimizingProperties());
      DefaultTableRuntimeFactory runtimeFactory = new DefaultTableRuntimeFactory();
      runtimeFactory.initializeLifecyclePlugins(Collections.singletonList(realPlugin));
      runtimeFactory.withTableLoader(ignored -> tableLoader.get());
      TableRuntimeCreator creator = runtimeFactory.accept(id, options).get();
      DefaultTableRuntimeStore store =
          new DefaultTableRuntimeStore(
              id, meta, creator.requiredStateKeys(), Collections.emptyList());
      DefaultTableRuntime runtime = spy((DefaultTableRuntime) creator.create(store));
      runtime.refresh(table);

      AtomicInteger commitInvocations = new AtomicInteger();
      AtomicBoolean injectLostPublishResponse = new AtomicBoolean(false);
      AtomicBoolean failProbeOnPublishLoss = new AtomicBoolean(false);
      FormatLifecyclePlugin observedPlugin =
          new ObservedCommitPaimonPlugin(
              realPlugin,
              table,
              commitInvocations,
              injectLostPublishResponse,
              failProbeOnPublishLoss,
              failSnapshotRead);

      if (persistedOutput != null) {
        long plannedSnapshot = nativeTable.snapshotManager().latestSnapshotId();
        store
            .begin()
            .updateState(
                DefaultTableRuntime.OPTIMIZING_STATE_KEY,
                state -> {
                  state.setLastFullOptimizingTime(0L);
                  // The planner prioritizes eligible MINOR work over FULL on DV tables.
                  state.setLastMinorOptimizingTime(System.currentTimeMillis());
                  return state;
                })
            .commit();
        refresh(table, runtime);
        assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
        controlPlane = createControlPlane(observedPlugin);
        OptimizingGroupCoordinator group = createGroup(controlPlane);
        controlPlane.attach(runtime, group);
        runtime.requestManagedEvaluation();
        long firstId =
            executeOneTaskToCommit(
                group,
                runtime,
                () -> {
                  injectLostPublishResponse.set(true);
                  failProbeOnPublishLoss.set(true);
                });
        await(
            () ->
                snapshotReadFailures.get() > 0
                    && nativeTable.snapshotManager().latestSnapshotId() == plannedSnapshot + 1L
                    && receiptValue(id.getId()).contains("IN_FLIGHT")
                    && lifecycleValue(id.getId()).contains("RECONCILING_COMMIT"));
        controlPlane.close();
        controlPlane = null;
        failSnapshotRead.set(false);
        assertPublishedFullRecovery(
            id,
            nativeTable,
            plannedSnapshot,
            firstId,
            creator,
            tableLoader,
            persistedOutput,
            observedPlugin,
            failSnapshotRead,
            snapshotReadFailures,
            readFailures > 0);
        return;
      }

      store
          .begin()
          .updateState(
              DefaultTableRuntime.OPTIMIZING_STATE_KEY,
              state -> {
                state.setLastFullOptimizingTime(System.currentTimeMillis());
                return state;
              })
          .commit();
      assertFalse(runtime.evaluatePendingInputAndTransition(table, 20, true));
      assertEquals(runtime.getCurrentSnapshotId(), runtime.getLastOptimizedSnapshotId());
      // The first evaluation without demand advances the health baseline; refresh again so only the
      // FULL deadline can wake scheduling.
      refresh(table, runtime);
      assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      assertFalse(runtime.shouldEvaluateCurrentAnalysis());
      TableAnalysisKey unchangedKey = runtime.getCurrentAnalysisKey().get();
      // Advance only the persisted FULL clock, leaving both snapshot and health keys unchanged.
      store
          .begin()
          .updateState(
              DefaultTableRuntime.OPTIMIZING_STATE_KEY,
              state -> {
                state.setLastFullOptimizingTime(0L);
                return state;
              })
          .commit();
      long oldFull = runtime.getLastFullOptimizingTime();
      long oldOptimized = runtime.getLastOptimizedSnapshotId();
      long oldChange = runtime.getLastOptimizedChangeSnapshotId();
      refresh(table, runtime);
      assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      assertEquals(unchangedKey, runtime.getCurrentAnalysisKey().get());
      assertEquals(runtime.getCurrentSnapshotId(), runtime.getLastOptimizedSnapshotId());
      assertEquals(
          runtime.getCurrentChangeSnapshotId(), runtime.getLastOptimizedChangeSnapshotId());

      AtomicBoolean failPersistence = new AtomicBoolean(!"none".equals(persistenceFailure));
      if (staleSkip && !"none".equals(persistenceFailure)) {
        doAnswer(
                call -> {
                  if ("before".equals(persistenceFailure) && failPersistence.getAndSet(false)) {
                    throw new PersistenceException("injected before FULL completion persistence");
                  }
                  Object result = call.callRealMethod();
                  if ("after".equals(persistenceFailure) && failPersistence.getAndSet(false)) {
                    throw new PersistenceException("injected lost FULL completion response");
                  }
                  return result;
                })
            .when(runtime)
            .persistManagedCompletion(
                any(), anyLong(), any(), anyLong(), anyLong(), anyLong(), anyBoolean(), anyLong());
      }

      controlPlane = createControlPlane(observedPlugin);
      OptimizingGroupCoordinator group = createGroup(controlPlane);
      controlPlane.attach(runtime, group);
      runtime.requestManagedEvaluation();

      if (!staleSkip) {
        List<String> expected = rows(nativeTable);
        DefaultTableRuntime readyRuntime = runtime;
        long firstId = executeOneTaskToCommit(group, readyRuntime, () -> {});
        await(
            () ->
                readyRuntime.getProcessId() == 0L
                    && readyRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
        assertEquals(
            ProcessStatus.SUCCESS,
            getAs(TableProcessMapper.class, m -> m.getProcessMeta(firstId)).getStatus());
        assertEquals(expected, rows(nativeTable));
        assertTrue(readyRuntime.getLastFullOptimizingTime() > oldFull);
        assertEquals(0L, readyRuntime.getFullRetryNotBefore());
        return;
      }

      AtomicReference<List<String>> visibleRef = new AtomicReference<>();
      AtomicLong snapshotRef = new AtomicLong();

      OptimizingControlPlaneRuntime activeControlPlane = controlPlane;
      DefaultTableRuntime activeRuntime = runtime;
      long firstId =
          executeOneTaskToCommit(
              group,
              runtime,
              () -> {
                if (readFailures == 0) {
                  try {
                    write(nativeTable, 1, 99);
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  }
                }
                try {
                  visibleRef.set(rows(nativeTable));
                  snapshotRef.set(nativeTable.latestSnapshot().get().id());
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
                if (readFailures > 0) {
                  failSnapshotRead.set(true);
                }
              });
      await(
          () ->
              activeRuntime.getProcessId() == 0L
                  && activeRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
      failSnapshotRead.set(false);
      List<String> visible = visibleRef.get();
      long snapshot = snapshotRef.get();
      if (readFailures > 0) {
        assertTrue(snapshotReadFailures.get() > 0, "snapshot read fault must actually fire");
      }
      assertEquals(1, commitInvocations.get());
      assertEquals(snapshot, nativeTable.latestSnapshot().get().id());
      assertClearedReceipt(id.getId());
      assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      assertEquals(visible, rows(nativeTable));
      assertEquals(oldFull, runtime.getLastFullOptimizingTime());
      assertEquals(oldOptimized, runtime.getLastOptimizedSnapshotId());
      assertEquals(oldChange, runtime.getLastOptimizedChangeSnapshotId());
      assertEquals(0, runtime.getProcessId());
      assertTrue(
          FullCompactionCompletion.isSkipped(
              getAs(TableProcessMapper.class, m -> m.getProcessMeta(firstId))));
      long deadline = runtime.getFullRetryNotBefore();
      assertTrue(deadline > System.currentTimeMillis());
      activeControlPlane.close();
      controlPlane = null;

      DefaultTableRuntimeStore restored =
          new DefaultTableRuntimeStore(
              id,
              getAs(TableRuntimeMapper.class, m -> m.selectRuntime(id.getId())),
              creator.requiredStateKeys(),
              getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates).stream()
                  .filter(s -> s.getTableId() == id.getId())
                  .collect(Collectors.toList()));
      runtime = (DefaultTableRuntime) creator.create(restored);
      assertEquals(deadline, runtime.getFullRetryNotBefore());
      assertFalse(planRewrite(realPlugin, runtime, table).isReady());
      runtime.refresh(table);
      assertFalse(runtime.evaluatePendingInputAndTransition(table, 20, false));
      assertEquals(runtime.getCurrentSnapshotId(), runtime.getLastOptimizedSnapshotId());
      assertEquals(
          runtime.getCurrentChangeSnapshotId(), runtime.getLastOptimizedChangeSnapshotId());
      refresh(table, runtime);
      assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      assertFalse(runtime.shouldEvaluateCurrentAnalysis());
      // Advance only the persisted deadline for a deterministic clock boundary; keep FULL time.
      restored
          .begin()
          .updateState(
              DefaultTableRuntime.OPTIMIZING_STATE_KEY,
              state -> {
                state.setFullRetryNotBefore(1);
                return state;
              })
          .commit();
      refresh(table, runtime);
      assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      controlPlane = createControlPlane(observedPlugin);
      OptimizingGroupCoordinator secondGroup = createGroup(controlPlane);
      controlPlane.attach(runtime, secondGroup);
      runtime.requestManagedEvaluation();
      DefaultTableRuntime secondRuntime = runtime;
      long secondId;
      if (readFailures > 1) {
        int previousFaults = snapshotReadFailures.get();
        secondId =
            executeOneTaskToCommit(secondGroup, secondRuntime, () -> failSnapshotRead.set(true));
        await(
            () ->
                secondRuntime.getProcessId() == 0L
                    && secondRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
        failSnapshotRead.set(false);
        assertTrue(snapshotReadFailures.get() > previousFaults);
        assertEquals(snapshot, nativeTable.latestSnapshot().get().id());
        assertEquals(oldFull, secondRuntime.getLastFullOptimizingTime());
        assertEquals(OptimizingStatus.IDLE, secondRuntime.getOptimizingStatus());
        assertEquals(0L, secondRuntime.getProcessId());
        assertTrue(secondRuntime.getFullRetryNotBefore() > System.currentTimeMillis());
        assertFalse(planRewrite(realPlugin, secondRuntime, table).isReady());
        restored
            .begin()
            .updateState(
                DefaultTableRuntime.OPTIMIZING_STATE_KEY,
                current -> {
                  current.setFullRetryNotBefore(1);
                  return current;
                })
            .commit();
        assertTrue(planRewrite(realPlugin, secondRuntime, table).isReady());
        refresh(table, secondRuntime);
        secondRuntime.requestManagedEvaluation();
      } else {
        secondId = firstId;
      }
      long successfulId = executeOneTaskToCommit(secondGroup, secondRuntime, () -> {});
      await(
          () ->
              secondRuntime.getProcessId() == 0L
                  && secondRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);
      assertEquals(
          ProcessStatus.SUCCESS,
          getAs(TableProcessMapper.class, m -> m.getProcessMeta(successfulId)).getStatus());
      assertEquals(snapshot + 1, nativeTable.latestSnapshot().get().id());
      assertEquals(successfulId, nativeTable.latestSnapshot().get().commitIdentifier());
      assertEquals(visible, rows(nativeTable));
      if (changelog) {
        ReadBuilder read = nativeTable.newReadBuilder();
        List<String> changes = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
            read.newRead()
                .createReader(
                    nativeTable
                        .newSnapshotReader()
                        .withSnapshot(snapshot + 1)
                        .withMode(ScanMode.CHANGELOG)
                        .read())) {
          reader.forEachRemaining(
              row ->
                  changes.add(
                      row.getRowKind().shortString() + ":" + row.getInt(0) + ":" + row.getInt(1)));
        }
        Collections.sort(changes);
        assertEquals(Arrays.asList("+I:1:10", "+I:2:20"), changes);
      }
      TableRuntimeOptimizingState state =
          restored.getState(DefaultTableRuntime.OPTIMIZING_STATE_KEY);
      assertEquals(0, state.getFullStaleSkipCount());
      assertEquals(0, state.getFullRetryNotBefore());
      assertEquals(readFailures > 1 ? secondId : firstId, state.getLastFullStaleProcessId());
      assertTrue(state.getLastFullOptimizingTime() > oldFull);
    } finally {
      if (controlPlane != null) {
        controlPlane.close();
      }
      if (id.getId() != null) {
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
  }

  private void assertPublishedFullRecovery(
      ServerTableIdentifier id,
      FileStoreTable nativeTable,
      long plannedSnapshot,
      long processId,
      TableRuntimeCreator creator,
      Supplier<PaimonTable> tableLoader,
      PersistedOutput persistedOutput,
      FormatLifecyclePlugin observedPlugin,
      AtomicBoolean failSnapshotRead,
      AtomicInteger snapshotReadFailures,
      boolean retrySnapshotRead)
      throws Exception {
    Snapshot published = nativeTable.snapshotManager().latestSnapshot();
    assertEquals(plannedSnapshot + 1L, published.id());
    assertEquals(Snapshot.CommitKind.COMPACT, published.commitKind());
    assertEquals(processId, published.commitIdentifier());
    List<String> visible = rows(nativeTable);
    assertEquals(Arrays.asList("1:10", "2:20"), visible);
    assertEquals(
        ProcessStatus.RUNNING,
        getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
    replacePersistedOutput(processId, persistedOutput);

    DefaultTableRuntimeStore restored =
        new DefaultTableRuntimeStore(
            id,
            getAs(TableRuntimeMapper.class, m -> m.selectRuntime(id.getId())),
            creator.requiredStateKeys(),
            getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates).stream()
                .filter(s -> s.getTableId() == id.getId())
                .collect(Collectors.toList()));
    DefaultTableRuntime recoveryRuntime = (DefaultTableRuntime) creator.create(restored);
    recoveryRuntime.refresh(tableLoader.get());
    OptimizingControlPlaneRuntime recoveryPlane = createControlPlane(observedPlugin);
    try {
      OptimizingGroupCoordinator recoveryGroup = createGroup(recoveryPlane);
      if (retrySnapshotRead) {
        int prevFaults = snapshotReadFailures.get();
        failSnapshotRead.set(true);
        try {
          recoveryPlane.attachAndRecover(recoveryRuntime, recoveryGroup);
          await(() -> snapshotReadFailures.get() > prevFaults);
          assertEquals(processId, recoveryRuntime.getProcessId());
          assertEquals(OptimizingStatus.COMMITTING, recoveryRuntime.getOptimizingStatus());
        } finally {
          failSnapshotRead.set(false);
        }
        recoveryPlane.refresh(recoveryRuntime);
      } else {
        recoveryPlane.attachAndRecover(recoveryRuntime, recoveryGroup);
      }
      await(
          () ->
              recoveryRuntime.getProcessId() == 0L
                  && recoveryRuntime.getOptimizingStatus() == OptimizingStatus.IDLE);

      assertEquals(0L, recoveryRuntime.getProcessId());
      assertEquals(OptimizingStatus.IDLE, recoveryRuntime.getOptimizingStatus());
      assertEquals(
          ProcessStatus.SUCCESS,
          getAs(TableProcessMapper.class, m -> m.getProcessMeta(processId)).getStatus());
      assertClearedReceipt(id.getId());
      assertEquals(published.id(), nativeTable.snapshotManager().latestSnapshotId());
      assertEquals(visible, rows(nativeTable));
    } finally {
      failSnapshotRead.set(false);
      recoveryPlane.close();
    }
  }

  private static Map<String, String> paimonOptimizingProperties() {
    Map<String, String> props = new HashMap<>();
    props.put("optimizing.enabled", "true");
    props.put("sync-table-meta.enabled", "false");
    props.put("expire-snapshots.enabled", "false");
    props.put("clean-orphans.enabled", "false");
    return props;
  }

  private static TableActionPlan planRewrite(
      FormatLifecyclePlugin plugin, DefaultTableRuntime runtime, PaimonTable table) {
    ActionDescriptor descriptor =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA,
                TableActionClass.REWRITE_DATA.defaultActionName(),
                ActionUrgency.REWRITE)
            .createdAtMillis(System.currentTimeMillis())
            .build();
    return plugin.plan(
        ActionPlanContext.builder(runtime, descriptor)
            .table(table)
            .availableCores(1.0)
            .maxInputSizePerThread(64L * 1024 * 1024)
            .build());
  }

  private OptimizingControlPlaneRuntime createControlPlane(FormatLifecyclePlugin plugin) {
    return new OptimizingControlPlaneRuntime(
        new Configurations(),
        Collections.singletonMap(TableFormat.PAIMON, plugin),
        ignored -> true,
        new TaskTimeoutReaper(60_000L, 60_000L));
  }

  private OptimizingGroupCoordinator createGroup(OptimizingControlPlaneRuntime controlPlane) {
    return controlPlane.createGroup(
        GROUP_NAME, new OptimizingGroupCoordinator.Config(1, 1, 1, 1, false, null));
  }

  private long executeOneTaskToCommit(
      OptimizingGroupCoordinator group, DefaultTableRuntime runtime, Runnable beforeComplete)
      throws Exception {
    OptimizingTask protocol = pollUntilTask(group);
    long processId = protocol.getTaskId().getProcessId();
    long attemptId =
        Long.parseLong(protocol.getProperties().getOrDefault(TaskProperties.TASK_ATTEMPT_ID, "1"));
    assertTrue(ackTask(group, "full-e2e", 1, protocol.getTaskId(), attemptId));
    ManagedOptimizingProcess process = group.process(processId);
    assertNotNull(process);
    PaimonPrimaryKeyCompactionInput input =
        (PaimonPrimaryKeyCompactionInput)
            process.taskRuntimes().get(0).getTaskDescriptor().getInput();
    assertTrue(input.isFullCompaction());
    ByteBuffer outputBytes =
        SerializationUtil.simpleSerialize(new PaimonPrimaryKeyCompactionExecutor(input).execute());
    beforeComplete.run();
    assertTrue(
        group.completeTask(
            "full-e2e",
            new OptimizingTaskResult(protocol.getTaskId(), 1).setTaskOutput(outputBytes)));
    return processId;
  }

  private static boolean ackTask(
      OptimizingGroupCoordinator group,
      String token,
      int threadId,
      OptimizingTaskId taskId,
      long attemptId) {
    ManagedOptimizingProcess process = group.process(taskId.getProcessId());
    return process != null && process.ack(taskId, token, threadId, attemptId);
  }

  private OptimizingTask pollUntilTask(OptimizingGroupCoordinator group) throws Exception {
    long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(30);
    while (System.currentTimeMillis() < deadline) {
      OptimizingTask task =
          group.pollTask(Collections.singleton(CapabilityTag.CPU_GENERAL), "full-e2e", 1, 0L);
      if (task != null) {
        return task;
      }
      Thread.sleep(20);
    }
    throw new AssertionError("Timed out waiting for FULL task from production control plane");
  }

  private void assertClearedReceipt(long tableId) {
    String value = receiptValue(tableId);
    assertFalse(value.contains("IN_FLIGHT"), value);
    if (!"0".equals(value)) {
      assertTrue(value.contains("\"state\":\"EMPTY\""), value);
      assertTrue(value.contains("\"processId\":0"), value);
    }
  }

  private String receiptValue(long tableId) {
    return getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates).stream()
        .filter(
            s -> s.getTableId() == tableId && s.getStateKey().equals(CommitReceiptStore.STATE_KEY))
        .map(TableRuntimeState::getStateValue)
        .findFirst()
        .orElse("0");
  }

  private String lifecycleValue(long tableId) {
    return getAs(TableRuntimeMapper.class, TableRuntimeMapper::selectAllStates).stream()
        .filter(
            s ->
                s.getTableId() == tableId
                    && s.getStateKey()
                        .equals(
                            org.apache.amoro.server.controlplane.reconcile.TableTransitions
                                .STATE_KEY))
        .map(TableRuntimeState::getStateValue)
        .findFirst()
        .orElse("");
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

  private static void replacePersistedOutput(long processId, PersistedOutput persistedOutput)
      throws Exception {
    try (SqlSession session = SqlSessionFactoryProvider.getInstance().get().openSession(true);
        PreparedStatement statement =
            session
                .getConnection()
                .prepareStatement(
                    "UPDATE task_runtime SET rewrite_output = ? WHERE process_id = ?")) {
      switch (persistedOutput) {
        case MISSING:
          statement.setNull(1, Types.BLOB);
          break;
        case CORRUPT:
          statement.setBytes(1, new byte[] {1, 2, 3});
          break;
        case WRONG_TYPE:
          statement.setBytes(1, OptimizingPayloadCodec.encode("invalid output class"));
          break;
        case LEGACY:
          ByteBuffer legacyBytes =
              SerializationUtil.simpleSerialize(
                  new org.apache.amoro.formats.paimon.optimizing.primary
                      .PaimonPrimaryKeyCompactionOutput());
          byte[] bytes = new byte[legacyBytes.remaining()];
          legacyBytes.get(bytes);
          statement.setBytes(1, bytes);
          break;
      }
      statement.setLong(2, processId);
      assertEquals(1, statement.executeUpdate());
    }
  }

  enum PersistedOutput {
    MISSING,
    CORRUPT,
    WRONG_TYPE,
    LEGACY
  }

  private static final class ObservedCommitPaimonPlugin implements FormatLifecyclePlugin {
    private final PaimonFormatLifecyclePlugin delegate;
    private final AmoroTable<?> plannerTable;
    private final AtomicInteger commitInvocations;
    private final AtomicBoolean injectLostPublishResponse;
    private final AtomicBoolean failProbeOnPublishLoss;
    private final AtomicBoolean failSnapshotRead;

    private ObservedCommitPaimonPlugin(
        PaimonFormatLifecyclePlugin delegate,
        AmoroTable<?> plannerTable,
        AtomicInteger commitInvocations,
        AtomicBoolean injectLostPublishResponse,
        AtomicBoolean failProbeOnPublishLoss,
        AtomicBoolean failSnapshotRead) {
      this.delegate = delegate;
      this.plannerTable = plannerTable;
      this.commitInvocations = commitInvocations;
      this.injectLostPublishResponse = injectLostPublishResponse;
      this.failProbeOnPublishLoss = failProbeOnPublishLoss;
      this.failSnapshotRead = failSnapshotRead;
    }

    @Override
    public String name() {
      return delegate.name();
    }

    @Override
    public void validateProperties(Map<String, String> properties) {
      delegate.validateProperties(properties);
    }

    @Override
    public void open(Map<String, String> properties) {
      delegate.open(properties);
    }

    @Override
    public void close() {
      delegate.close();
    }

    @Override
    public void availableExecuteEngines(Collection<ExecuteEngine> allAvailableEngines) {
      delegate.availableExecuteEngines(allAvailableEngines);
    }

    @Override
    public Set<TableFormat> supportedFormats() {
      return delegate.supportedFormats();
    }

    @Override
    public boolean isOptimizingEnabled(TableFormat format) {
      return delegate.isOptimizingEnabled(format);
    }

    @Override
    public boolean isOptimizingEligible(TableRuntime runtime) {
      return delegate.isOptimizingEligible(runtime);
    }

    @Override
    public Set<TableActionClass> supportedActionClasses(TableFormat format) {
      return delegate.supportedActionClasses(format);
    }

    @Override
    public List<String> supportedActionNames(TableFormat format, TableActionClass actionClass) {
      return delegate.supportedActionNames(format, actionClass);
    }

    @Override
    public List<StateKey<?>> requiredStates(TableFormat format) {
      return delegate.requiredStates(format);
    }

    @Override
    public Optional<Duration> initialDelay(TableFormat format, String actionName) {
      return delegate.initialDelay(format, actionName);
    }

    @Override
    public Optional<Duration> scheduleInterval(
        TableFormat format, TableRuntime runtime, String actionName) {
      return delegate.scheduleInterval(format, runtime, actionName);
    }

    @Override
    public ActionConflictPolicy conflictPolicy(TableFormat format) {
      return delegate.conflictPolicy(format);
    }

    @Override
    public TableActionEvaluation evaluate(ActionEvalContext context) {
      return delegate.evaluate(context);
    }

    @Override
    public TableActionPlan plan(ActionPlanContext context) {
      return delegate.plan(context.toBuilder().table(plannerTable).build());
    }

    @Override
    public Optional<String> recoveryCommitToken(List<StagedTaskDescriptor<?, ?, ?>> tasks) {
      return delegate.recoveryCommitToken(tasks);
    }

    @Override
    public Optional<String> extractCommitToken(TableActionPlan plan) {
      return delegate.extractCommitToken(plan);
    }

    @Override
    public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
      return delegate
          .createCommitter(context)
          .map(
              real ->
                  new TableOptimizingCommitter() {
                    @Override
                    public void commit() throws OptimizingCommitException {
                      commit(CommitMode.NORMAL);
                    }

                    @Override
                    public void commit(CommitMode mode) throws OptimizingCommitException {
                      commitInvocations.incrementAndGet();
                      real.commit(mode);
                      if (injectLostPublishResponse.compareAndSet(true, false)) {
                        if (failProbeOnPublishLoss.compareAndSet(true, false)) {
                          failSnapshotRead.set(true);
                        }
                        throw new OptimizingCommitException(
                            "injected lost commit response after publication", true);
                      }
                    }
                  });
    }

    @Override
    public boolean supportsManagedCommitRecovery(TableFormat format) {
      return delegate.supportsManagedCommitRecovery(format);
    }

    @Override
    public CommitPublicationProbe publicationProbe(TableFormat format) {
      return delegate.publicationProbe(format);
    }

    @Override
    public Optional<TableProcess> recoverExternalAction(
        TableRuntime runtime, TableProcessStore store) throws RecoverProcessFailedException {
      return delegate.recoverExternalAction(runtime, store);
    }

    @Override
    public boolean supportsRecoveryCommitReplay() {
      return delegate.supportsRecoveryCommitReplay();
    }

    @Override
    public boolean supportsReplanOnRecovery(Supplier<AmoroTable<?>> table, OptimizingType type) {
      return delegate.supportsReplanOnRecovery(table, type);
    }

    @Override
    public boolean supportsReplanOnRecovery(OptimizingType type) {
      return delegate.supportsReplanOnRecovery(type);
    }

    @Override
    public boolean supportsReadOnlyFullReconciliation() {
      return delegate.supportsReadOnlyFullReconciliation();
    }
  }

  private static FileStoreTable snapshotReadFailureTable(
      FileStoreTable table, AtomicBoolean fail, AtomicInteger failures) {
    FileIO delegate = table.fileIO();
    FileIO faulty =
        (FileIO)
            Proxy.newProxyInstance(
                FileIO.class.getClassLoader(),
                new Class<?>[] {FileIO.class},
                (InvocationHandler & Serializable)
                    (proxy, method, args) -> {
                      if (fail.get()
                          && Arrays.asList(
                                  "exists",
                                  "listStatus",
                                  "getFileStatus",
                                  "newInputStream",
                                  "readFileUtf8")
                              .contains(method.getName())
                          && args != null
                          && args.length > 0
                          && args[0] instanceof org.apache.paimon.fs.Path
                          && (args[0].toString().endsWith("/snapshot")
                              || args[0].toString().contains("/snapshot/"))) {
                        failures.incrementAndGet();
                        throw new IOException("injected pre-commit snapshot read failure");
                      }
                      try {
                        return method.invoke(delegate, args);
                      } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                      }
                    });
    return FileStoreTableFactory.create(faulty, table.location(), table.schema());
  }

  private static void refresh(PaimonTable table, DefaultTableRuntime runtime) {
    TableService tables = mock(TableService.class);
    doReturn(table).when(tables).loadTable(any());
    TableRuntimeRefreshExecutor refresh = new TableRuntimeRefreshExecutor(tables, 1, 60000, 20);
    try {
      refresh.execute(runtime);
    } finally {
      refresh.gracefulShutdown();
    }
  }

  private static void write(FileStoreTable table, int id, int value) throws Exception {
    BatchWriteBuilder builder = table.newBatchWriteBuilder();
    try (BatchTableWrite write = builder.newWrite();
        BatchTableCommit commit = builder.newCommit()) {
      write.write(GenericRow.of(id, value));
      commit.commit(write.prepareCommit());
    }
  }

  private static List<String> rows(FileStoreTable table) throws Exception {
    ReadBuilder read = table.newReadBuilder();
    List<String> rows = new ArrayList<>();
    try (RecordReader<InternalRow> reader = read.newRead().createReader(read.newScan().plan())) {
      reader.forEachRemaining(row -> rows.add(row.getInt(0) + ":" + row.getInt(1)));
    }
    Collections.sort(rows);
    return rows;
  }
}
