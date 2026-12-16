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

package org.apache.amoro.server.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.controlplane.ControlFailure;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.lance.LanceLifecyclePluginContract;
import org.apache.amoro.controlplane.lance.SimulatedLanceTable;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.formats.paimon.controlplane.PaimonCommitPublicationProbe;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.ProcessStatusInfo;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.server.controlplane.dispatch.ReadyProcessRing;
import org.apache.amoro.server.controlplane.envelope.ControlPhase;
import org.apache.amoro.server.controlplane.envelope.FormatCodeRegistry;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.controlplane.persistence.VersionedTableControlStore;
import org.apache.amoro.server.controlplane.reconcile.ActionArbiter;
import org.apache.amoro.server.controlplane.reconcile.LifecycleMetrics;
import org.apache.amoro.server.controlplane.reconcile.TableLifecycleController;
import org.apache.amoro.server.controlplane.reconcile.TableTransitions;
import org.apache.amoro.server.controlplane.scheduler.AsyncExternalActionTracker;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.sharding.EpochShardCoordinator;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.TableRuntimeMeta;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.process.TableProcessMeta;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SnapshotManager;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.zip.CRC32;

class TestControlPlaneEndToEndSimulatedMerge {
  private static final String GROUP = "group";
  private static final ActionDescriptor REWRITE =
      ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
          .build();
  private static final ActionDescriptor EXPIRE =
      ActionDescriptor.builder(
              TableActionClass.EXPIRE_VERSIONS, "expire-versions", ActionUrgency.LOW_GC)
          .build();

  @TempDir Path directory;

  @BeforeAll
  static void setUpDerby() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @AfterAll
  static void cleanUpDerby() {
    ControlPlaneDerbyFixture.clearAll();
  }

  @Test
  void icebergMergesExactRowsThenExpiresOnlyAfterPinRelease() throws Exception {
    try (Harness h = new Harness("iceberg-e2e", TableFormat.ICEBERG)) {
      AmoroTable<?> table = h.derby.table(h.id);
      FormatLifecyclePlugin plugin = h.plugin;
      List<Path> original = fragments("iceberg-f", 100, 150, 200, 50);
      List<String> expected = SimulatedLanceTable.readRows(original);
      AtomicReference<List<Path>> current = new AtomicReference<>(original);
      AtomicReference<Map<String, String>> snapshotSummary = new AtomicReference<>();
      Set<Long> history = ConcurrentHashMap.newKeySet();
      history.add(1L);
      AtomicLong expiryProcess = new AtomicLong();
      TableProcess expiryJob = mock(TableProcess.class);
      when(expiryJob.getAction()).thenReturn(Action.register(EXPIRE.getActionName()));
      when(h.engine.submitTableProcess(any(TableProcess.class), any(String.class)))
          .thenAnswer(
              call -> {
                assertEquals(
                    "amoro-" + h.id.getId() + "-" + expiryProcess.get() + "-r0",
                    call.getArgument(1));
                assertTrue(new VersionPinStore().loadOrGetActivePins(h.id.getId()).isEmpty());
                assertTrue(history.containsAll(Arrays.asList(1L, 2L)));
                return "iceberg-expiry-S1";
              });
      when(h.engine.getStatusInfo("iceberg-expiry-S1"))
          .thenAnswer(
              call -> {
                history.remove(1L);
                return ProcessStatusInfo.of(ProcessStatus.SUCCESS);
              });
      h.configureActions(
          EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.EXPIRE_VERSIONS));
      when(plugin.evaluateAll(any()))
          .thenAnswer(
              call -> {
                ActionEvalContext context = call.getArgument(0);
                if (context.getActionClass() == TableActionClass.REWRITE_DATA
                    && snapshotSummary.get() == null) {
                  return Collections.singletonList(necessary(REWRITE, 1));
                }
                if (context.getActionClass() == TableActionClass.EXPIRE_VERSIONS
                    && history.contains(1L)) {
                  return Collections.singletonList(
                      necessary(EXPIRE, snapshotSummary.get() == null ? 1 : 2));
                }
                return Collections.emptyList();
              });
      when(plugin.plan(any()))
          .thenAnswer(
              call -> {
                ActionPlanContext context = call.getArgument(0);
                if (context.getDescriptor().equals(REWRITE)) {
                  h.assertPinBeforePlan(1);
                  assertEquals(ActionArbiter.RejectionReason.BLOCKED_BY_PINS, h.rejection(EXPIRE));
                  return optimizerPlan(context, current.get());
                }
                assertEquals(ActionArbiter.RejectionReason.ACTIVE_CONFLICT, h.rejection(EXPIRE));
                assertEquals(
                    ExecutionRequirement.externalAsyncEngine("engine"),
                    context.getAdmittedRequirement());
                expiryProcess.set(context.getProcessId());
                return TableActionPlan.externalAsyncEngine(
                    EXPIRE,
                    TableVersionStamp.empty(),
                    expiryProcess.get(),
                    ExternalAsyncJobSpec.of(
                        EXPIRE.getActionName(), "engine", Collections.emptyMap(), 0, expiryJob));
              });
      when(plugin.createCommitter(any()))
          .thenAnswer(
              call -> {
                ActionCommitContext context = call.getArgument(0);
                return Optional.of(
                    (TableOptimizingCommitter)
                        () -> {
                          h.assertInFlight(context.getProcessId());
                          current.set(Collections.singletonList(output(context)));
                          snapshotSummary.set(
                              Collections.singletonMap(
                                  "amoro.commit-token", context.getCommitToken()));
                          assertTrue(history.add(2L));
                        });
              });

      h.start(table, 1);
      long rewrite = h.awaitReady();
      assertEquals(CommitReceipt.State.EMPTY, h.receipts.loadOrGetReceipt(h.id.getId()).getState());
      h.runOptimizer(
          CapabilityTag.CPU_GENERAL, TaskOperation.MERGE, directory.resolve("iceberg-S2"));
      h.await(() -> expiryProcess.get() > 0);
      h.awaitIdle(expiryProcess.get());
      h.assertSuccess(rewrite);
      assertEquals(
          "iceberg-expiry-S1", h.derby.process(expiryProcess.get()).getExternalProcessIdentifier());
      assertEquals(Collections.singleton(2L), history);
      assertEquals(
          CommitReceipt.defaultCommitToken(rewrite),
          snapshotSummary.get().get("amoro.commit-token"));
      assertExactRows(expected, current.get(), 500);
      assertEquals(1, current.get().size());
      h.assertPhaseOrder(
          ControlPhase.IDLE,
          ControlPhase.EVALUATING,
          ControlPhase.PLANNING,
          ControlPhase.EXECUTING,
          ControlPhase.COMMITTING,
          ControlPhase.IDLE);
    }
  }

  @Test
  void paimonRecoversPublishedCompactSnapshotAfterRestartWithoutASecondCommit() throws Exception {
    try (Harness h = new Harness("paimon-e2e", TableFormat.PAIMON)) {
      FileStoreTable nativeTable = mock(FileStoreTable.class);
      SnapshotManager snapshots = mock(SnapshotManager.class);
      when(nativeTable.snapshotManager()).thenReturn(snapshots);
      when(snapshots.earliestSnapshotId()).thenReturn(1L);
      @SuppressWarnings("unchecked")
      AmoroTable<FileStoreTable> table = mock(AmoroTable.class);
      when(table.id()).thenReturn(h.id.getIdentifier());
      when(table.format()).thenReturn(TableFormat.PAIMON);
      when(table.originalTable()).thenReturn(nativeTable);
      Snapshot p1 = mock(Snapshot.class);
      when(p1.id()).thenReturn(1L);
      AtomicReference<Snapshot> latest = new AtomicReference<>(p1);
      AtomicBoolean readUnavailable = new AtomicBoolean(true);
      when(snapshots.latestSnapshot())
          .thenAnswer(
              call -> {
                Snapshot snapshot = latest.get();
                if (snapshot != p1 && readUnavailable.get()) {
                  throw new UncheckedIOException(
                      new IOException("Simulated Paimon metadata read timeout"));
                }
                return snapshot;
              });
      List<Path> original = fragments("paimon-bucket0-L0-", 113, 87, 200);
      List<String> expected = SimulatedLanceTable.readRows(original);
      AtomicReference<Path> compacted = new AtomicReference<>();
      AtomicReference<String> publishedToken = new AtomicReference<>();
      AtomicInteger commits = new AtomicInteger();
      h.configureActions(Collections.singleton(TableActionClass.REWRITE_DATA));
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(
              call ->
                  latest.get() == p1
                      ? Collections.singletonList(necessary(REWRITE, 1))
                      : Collections.emptyList());
      when(h.plugin.plan(any()))
          .thenAnswer(
              call -> {
                h.assertPinBeforePlan(1);
                ActionPlanContext context = call.getArgument(0);
                return optimizerPlan(context, original, 9_403L);
              });
      String commitUser = " sim:paimon:bucket-0 ";
      when(h.plugin.extractCommitToken(any()))
          .thenAnswer(
              call -> {
                TableActionPlan plan = call.getArgument(0);
                return Optional.of(
                    PaimonCommitPublicationProbe.encodeCommitToken(
                        commitUser, plan.getPlannedProcessId()));
              });
      when(h.plugin.publicationProbe(TableFormat.PAIMON))
          .thenReturn(new PaimonCommitPublicationProbe());
      when(h.plugin.createCommitter(any()))
          .thenAnswer(
              call -> {
                ActionCommitContext context = call.getArgument(0);
                return Optional.of(
                    (TableOptimizingCommitter)
                        () -> {
                          h.assertInFlight(context.getProcessId());
                          assertEquals(1, commits.incrementAndGet());
                          Snapshot p2 = mock(Snapshot.class);
                          when(p2.id()).thenReturn(2L);
                          when(p2.commitKind()).thenReturn(Snapshot.CommitKind.COMPACT);
                          when(p2.commitUser()).thenReturn(commitUser);
                          when(p2.commitIdentifier()).thenReturn(context.getProcessId());
                          when(p2.timeMillis()).thenReturn(2L);
                          compacted.set(output(context));
                          publishedToken.set(
                              PaimonCommitPublicationProbe.encodeCommitToken(
                                  commitUser, context.getProcessId()));
                          latest.set(p2);
                          throw new IllegalStateException(
                              "Storage committed before the simulated transport timeout");
                        });
              });

      h.start(table, 1);
      long process = h.awaitReady();
      assertEquals(9_403L, process);
      assertEquals(process, h.pins.loadOrGetActivePins(h.id.getId()).get(0).getProcessId());
      assertEquals(OptimizingStatus.MAJOR_OPTIMIZING, h.envelope.getProjectedStatus());
      assertEquals("MAJOR", h.derby.process(process).getProcessType());
      assertEquals(
          OptimizingStatus.MAJOR_OPTIMIZING.getCode(),
          h.derby
              .read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(h.id.getId()))
              .getStatusCode());
      h.runOptimizer(
          CapabilityTag.CPU_GENERAL, TaskOperation.MERGE, directory.resolve("paimon-bucket0-P2"));
      h.await(() -> h.envelope.getPhase() == ControlPhase.RECONCILING_COMMIT);
      assertEquals(Snapshot.CommitKind.COMPACT, latest.get().commitKind());
      assertEquals(2L, latest.get().id());
      assertEquals(ProcessStatus.RUNNING, h.derby.process(process).getStatus());
      h.assertInFlight(process);
      assertEquals(ActionArbiter.RejectionReason.BLOCKED_BY_PINS, h.rejection(EXPIRE));
      assertEquals(original.size(), original.stream().filter(Files::exists).count());
      assertEquals(
          publishedToken.get(),
          new CommitReceiptStore().loadOrGetReceipt(h.id.getId()).getCommitToken());
      h.stop();
      assertTrue(h.shards.transferBucket(h.bucket, h.bucket, "node-1", "node-2", 1));
      readUnavailable.set(false);
      h.start(table, 2);
      h.awaitIdle(process);
      assertTrue(h.visited.contains(ControlPhase.RECONCILING_COMMIT));
      assertEquals(1, h.controller.commitProbeResolutions());
      h.assertSuccess(process);
      assertEquals(1, commits.get());
      assertExactRows(expected, Collections.singletonList(compacted.get()), 400);
    }
  }

  @Test
  void lanceSerializesCpuCompactionAndGpuIndexOnTheCompactedManifest() throws Exception {
    TableFormat lance = TableFormat.register(FormatLifecyclePlugin.LANCE_FORMAT_NAME);
    try (Harness h = new Harness("lance-e2e", lance)) {
      SimulatedLanceTable table =
          new SimulatedLanceTable(h.id.getIdentifier(), directory, 13, 7, 35, 45);
      List<String> expected = SimulatedLanceTable.readRows(table.manifest().fragments);
      LanceLifecyclePluginContract contract = new LanceLifecyclePluginContract(false);
      h.configureActions(contract.supportedActionClasses(lance));
      when(h.plugin.conflictPolicy(lance)).thenReturn(contract.conflictPolicy(lance));
      when(h.plugin.publicationProbe(lance)).thenReturn(contract.publicationProbe(lance));
      when(h.plugin.evaluateAll(any()))
          .thenAnswer(call -> contract.evaluateAll(call.getArgument(0)));
      when(h.plugin.plan(any()))
          .thenAnswer(
              call -> {
                ActionPlanContext context = call.getArgument(0);
                long version =
                    context.getDescriptor().getActionClass() == TableActionClass.REWRITE_DATA
                        ? 1
                        : 2;
                h.assertPinBeforePlan(version);
                assertEquals(version, table.manifest().version);
                // The Derby task decoder uses the existing RewriteStageTask transport for this
                // simulation.
                return optimizerPlan(context, table.manifest().fragments);
              });
      when(h.plugin.createCommitter(any()))
          .thenAnswer(
              call -> {
                ActionCommitContext context = call.getArgument(0);
                return Optional.of(
                    (TableOptimizingCommitter)
                        () -> {
                          h.assertInFlight(context.getProcessId());
                          SimulatedLanceTable.Manifest manifest = table.manifest();
                          boolean rewrite =
                              context.getDescriptor().getActionClass()
                                  == TableActionClass.REWRITE_DATA;
                          try {
                            table.publish(
                                context.getTargetVersionId(),
                                rewrite
                                    ? Collections.singletonList(output(context))
                                    : manifest.fragments,
                                rewrite ? null : output(context),
                                LanceLifecyclePluginContract.transactionId(
                                    context.getCommitToken()));
                          } catch (IOException failure) {
                            throw new UncheckedIOException(failure);
                          }
                        });
              });

      h.start(table, 1);
      long rewrite = h.awaitReady();
      assertEquals("REWRITE_DATA", h.derby.process(rewrite).getActionClass());
      assertNull(h.poll(CapabilityTag.GPU_VECTOR));
      assertEquals(1, h.lanes.loadOrGetActiveLanes(h.id.getId()).size());
      h.runOptimizer(
          CapabilityTag.CPU_GENERAL, TaskOperation.MERGE, directory.resolve("f-compacted"));

      long index = h.awaitNextReady(rewrite);
      h.assertSuccess(rewrite);
      assertEquals("BUILD_INDEX", h.derby.process(index).getActionClass());
      assertEquals(2, table.manifest().version);
      assertEquals(1, table.manifest().fragments.size());
      assertExactRows(expected, table.manifest().fragments, 100);
      assertEquals(1, h.lanes.loadOrGetActiveLanes(h.id.getId()).size());
      assertEquals(ActionArbiter.RejectionReason.ACTIVE_CONFLICT, h.rejection(REWRITE));
      assertNull(h.poll(CapabilityTag.CPU_GENERAL));
      h.runOptimizer(CapabilityTag.GPU_VECTOR, TaskOperation.INDEX, directory.resolve("ivf-pq-v2"));
      h.awaitIdle(index);
      h.assertSuccess(index);
      assertEquals(3, table.manifest().version);
      List<String> entries = Files.readAllLines(table.manifest().index, StandardCharsets.UTF_8);
      assertEquals("IVF_PQ@2", entries.remove(0));
      assertEquals(100, entries.size());
      for (int i = 0; i < entries.size(); i++) {
        assertEquals(Integer.toString(i), entries.get(i));
      }
      assertExactRows(expected, table.manifest().fragments, 100);
    }
  }

  private List<Path> fragments(String prefix, int... counts) throws IOException {
    List<Path> result = new ArrayList<>();
    int id = 0;
    for (int count : counts) {
      List<String> rows = new ArrayList<>();
      for (int i = 0; i < count; i++) {
        rows.add(id + "," + ((id * 29) % 131));
        id++;
      }
      result.add(
          Files.write(directory.resolve(prefix + result.size()), rows, StandardCharsets.UTF_8));
    }
    return result;
  }

  private static TableActionEvaluation necessary(ActionDescriptor action, long version) {
    TableVersionStamp stamp = TableVersionStamp.singleDomain(version, version);
    return action.getActionClass().isOptimizingLane()
        ? TableActionEvaluation.necessary(action, stamp, stamp)
        : TableActionEvaluation.necessaryWithRequirement(
            action,
            stamp,
            TableVersionStamp.empty(),
            ExecutionRequirement.externalAsyncEngine("engine"));
  }

  private static TableActionPlan optimizerPlan(ActionPlanContext context, List<Path> fragments)
      throws IOException {
    return optimizerPlan(context, fragments, context.getProcessId());
  }

  private static TableActionPlan optimizerPlan(
      ActionPlanContext context, List<Path> fragments, long processId) throws IOException {
    DataFile[] files = new DataFile[fragments.size()];
    for (int i = 0; i < files.length; i++) {
      Path file = fragments.get(i);
      files[i] = dataFile(file, Files.readAllLines(file, StandardCharsets.UTF_8).size());
    }
    RewriteFilesInput input =
        new RewriteFilesInput(
            files, new DataFile[0], new ContentFile<?>[0], new ContentFile<?>[0], null);
    input.option(
        "manifest-version",
        context
            .getExpectedPinnedVersion()
            .versionOf(TableVersionStamp.DEFAULT_DOMAIN)
            .map(String::valueOf)
            .orElse(""));
    RewriteStageTask task =
        new RewriteStageTask(
            context.getTableRuntime().getTableIdentifier().getId(),
            "",
            input,
            new java.util.HashMap<>());
    return TableActionPlan.optimizerTasks(
        context.getDescriptor(),
        context.getExpectedPinnedVersion(),
        processId,
        true,
        Collections.singletonList(task),
        null,
        null,
        0,
        OptimizingType.MAJOR);
  }

  private static DataFile dataFile(Path path, int records) throws IOException {
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(path.toString())
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(Files.size(path))
        .withRecordCount(records)
        .build();
  }

  private static Path output(ActionCommitContext context) {
    RewriteFilesOutput output = (RewriteFilesOutput) context.getSuccessTasks().get(0).getOutput();
    return Paths.get(output.getDataFiles()[0].path().toString());
  }

  private static void assertExactRows(List<String> expected, List<Path> compacted, int count)
      throws IOException {
    List<String> actual = SimulatedLanceTable.readRows(compacted);
    assertEquals(count, actual.size());
    List<String> sortedExpected = new ArrayList<>(expected);
    Collections.sort(sortedExpected);
    Collections.sort(actual);
    assertEquals(sortedExpected, actual);
    assertEquals(checksum(sortedExpected), checksum(actual));
  }

  private static long checksum(List<String> rows) {
    CRC32 crc = new CRC32();
    for (String row : rows) {
      crc.update(row.getBytes(StandardCharsets.UTF_8));
      crc.update('\n');
    }
    return crc.getValue();
  }

  private enum TaskOperation {
    MERGE,
    INDEX
  }

  private static final class Harness implements AutoCloseable {
    private static final AtomicLong PROCESS_IDS = new AtomicLong(450_000);
    private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
    private final EpochShardCoordinator shards = new EpochShardCoordinator();
    private final ServerTableIdentifier id;
    private final String bucket;
    private final FormatLifecyclePlugin plugin = mock(FormatLifecyclePlugin.class);
    private final ExecuteEngine engine = mock(ExecuteEngine.class);
    private final List<ControlPhase> visited = new CopyOnWriteArrayList<>();
    private final Set<Long> committedReceipts = ConcurrentHashMap.newKeySet();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private CommitReceiptStore receipts;
    private VersionPinStore pins;
    private ActionLaneStore lanes;
    private ReadyProcessRing ring;
    private TableTransitions transitions;
    private TableControlEnvelope envelope;
    private TableLifecycleController controller;
    private SingleFlightMailBoxScheduler scheduler;
    private BoundedAsyncStagePools pools;
    private AsyncExternalActionTracker external;

    private Harness(String name, TableFormat format) {
      bucket = name.substring(0, 4);
      id = derby.createTable(name, format, 0);
      TableRuntimeMeta meta =
          derby.read(TableRuntimeMapper.class, mapper -> mapper.selectRuntime(id.getId()));
      long state = meta.getStateVersion();
      meta.setBucketId(bucket);
      AtomicBoolean projected = new AtomicBoolean();
      new VersionedTableControlStore().updateRuntimeCas(meta, 0, state, () -> projected.set(true));
      assertTrue(projected.get());
      assertTrue(shards.transferBucket(bucket, bucket, null, "node-1", 0));
    }

    private void configureActions(Set<TableActionClass> actions) {
      when(plugin.supportedActionClasses(id.getFormat())).thenReturn(actions);
      when(plugin.conflictPolicy(id.getFormat())).thenCallRealMethod();
      when(plugin.publicationProbe(id.getFormat())).thenCallRealMethod();
      when(plugin.isActionEnabled(any(), any())).thenCallRealMethod();
    }

    private void start(AmoroTable<?> table, long epoch) {
      receipts = new CommitReceiptStore();
      pins =
          new VersionPinStore() {
            @Override
            public void removePin(long tableId, long processId, Long expectedShardEpoch) {
              if (NestedSqlSession.hasActiveSession()) {
                CommitReceipt receipt = receipts.loadOrGetReceipt(tableId);
                if (receipt.getProcessId() == processId
                    && receipt.getState() == CommitReceipt.State.COMMITTED) {
                  NestedSqlSession.registerAfterCommit(() -> committedReceipts.add(processId));
                }
              }
              super.removePin(tableId, processId, expectedShardEpoch);
            }
          };
      lanes = new ActionLaneStore();
      ring = new ReadyProcessRing();
      pools = new BoundedAsyncStagePools(1, 1, 1, 32, 1, 16);
      external =
          new AsyncExternalActionTracker(pools, 10, 1000, System::nanoTime, new long[] {5, 10, 20});
      transitions =
          new TableTransitions(
                  pins,
                  lanes,
                  receipts,
                  ring,
                  external,
                  pools,
                  name -> engine,
                  PROCESS_IDS::incrementAndGet,
                  TimeUnit.SECONDS.toNanos(30))
              .enableUnifiedMaintenance(null, new LifecycleMetrics(), new Configurations());
      TableRuntime runtime = mock(TableRuntime.class);
      when(runtime.getFormat()).thenReturn(id.getFormat());
      when(runtime.getTableIdentifier()).thenReturn(id);
      envelope =
          new TableControlEnvelope(
              id.getId(), new FormatCodeRegistry().register(id.getFormat().name()));
      envelope.setShardEpoch(epoch);
      envelope.setGroupName(GROUP);
      envelope.observeVersions(1, -1);
      String owner = "node-" + epoch;
      assertTrue(shards.verifyNodeOwnsBucket(bucket, bucket, owner, epoch));
      scheduler =
          new SingleFlightMailBoxScheduler(
              1,
              scheduled -> {
                visited.add(scheduled.getPhase());
                try {
                  Either<ControlFailure, SingleFlightMailBoxScheduler.ReconcileResult> result =
                      controller.reconcile(scheduled);
                  if (result.isLeft() && controller.casConflictCount() > 0) {
                    throw new AssertionError(
                        "Unexpected lifecycle CAS conflict: " + result.getLeft());
                  }
                  if (result.isLeft() && result.getLeft().getCause() != null) {
                    throw new AssertionError(
                        "Unexpected lifecycle failure", result.getLeft().getCause());
                  }
                  return result;
                } catch (RuntimeException | Error error) {
                  failure.compareAndSet(null, error);
                  throw error;
                }
              });
      controller =
          new TableLifecycleController(
              envelope,
              runtime,
              plugin,
              () -> table,
              () -> shards.getAuthoritativeEpoch(bucket, bucket),
              () -> false,
              scheduled -> scheduler.wakeUp(scheduled, 0),
              transitions);
      assertTrue(scheduler.register(envelope));
      assertTrue(scheduler.wakeUp(envelope, 0));
    }

    private ActionArbiter.RejectionReason rejection(ActionDescriptor candidate) {
      return new ActionArbiter(plugin.conflictPolicy(id.getFormat()))
          .rejectionReason(
              candidate,
              new ActionLaneStore().loadOrGetActiveLanes(id.getId()),
              Collections.emptyList(),
              new VersionPinStore().loadOrGetActivePins(id.getId()),
              System.currentTimeMillis());
    }

    private void assertPinBeforePlan(long version) {
      assertFalse(NestedSqlSession.hasActiveSession());
      assertEquals(ControlPhase.PLANNING, envelope.getPhase());
      assertEquals(1, new VersionPinStore().loadOrGetActivePins(id.getId()).size());
      assertEquals(
          version,
          new VersionPinStore().loadOrGetActivePins(id.getId()).get(0).getPinnedVersionId());
    }

    private void assertInFlight(long process) {
      CommitReceipt receipt = new CommitReceiptStore().loadOrGetReceipt(id.getId());
      assertEquals(CommitReceipt.State.IN_FLIGHT, receipt.getState());
      assertEquals(process, receipt.getProcessId());
    }

    private long awaitReady() {
      return awaitNextReady(0);
    }

    private long awaitNextReady(long previous) {
      await(() -> ring.readyTaskCount() == 1 && envelope.getActiveProcessId() != previous);
      assertEquals(ControlPhase.EXECUTING, envelope.getPhase());
      return envelope.getActiveProcessId();
    }

    private TaskRuntime<?> poll(CapabilityTag capability) {
      return ring.pollTask(
          GROUP,
          Collections.singleton(capability),
          capability.equals(CapabilityTag.CPU_GENERAL) ? "cpu-opt-1" : "gpu-opt-1",
          0,
          transitions::scheduleTask);
    }

    private void runOptimizer(CapabilityTag capability, TaskOperation operation, Path file)
        throws IOException {
      assertEquals(1, ring.readyTaskCount());
      TaskRuntime<?> task = poll(capability);
      assertNotNull(task);
      assertEquals(
          TaskRuntime.Status.SCHEDULED,
          derby
              .read(
                  OptimizingProcessMapper.class,
                  mapper ->
                      mapper.selectOptimizeTaskMeta(
                          id.getId(), task.getProcessId(), task.getTaskId().getTaskId()))
              .getStatus());
      assertEquals(0, ring.readyTaskCount());
      RewriteFilesInput input =
          SerializationUtil.simpleDeserialize(task.extractProtocolTask().getTaskInput());
      List<Path> fragments = new ArrayList<>();
      for (DataFile fragment : input.rewrittenDataFiles()) {
        fragments.add(Paths.get(fragment.path().toString()));
      }
      List<String> rows = SimulatedLanceTable.readRows(fragments);
      if (operation == TaskOperation.INDEX) {
        rows.replaceAll(row -> row.substring(0, row.indexOf(',')));
        rows.add(0, "IVF_PQ@" + input.getOptions().get("manifest-version"));
      }
      Files.write(file, rows, StandardCharsets.UTF_8);
      RewriteFilesOutput output =
          new RewriteFilesOutput(
              new DataFile[] {dataFile(file, rows.size())},
              new DeleteFile[0],
              Collections.emptyMap());
      task.getTaskDescriptor().setOutputBytes(SerializationUtil.simpleSerialize(output).array());
      task.setStatus(TaskRuntime.Status.SUCCESS);
      derby.write(OptimizingProcessMapper.class, mapper -> mapper.updateTaskRuntime(task));
      assertTrue(scheduler.wakeUp(envelope, 0));
    }

    private void awaitIdle(long process) {
      await(
          () ->
              envelope.getPhase() == ControlPhase.IDLE
                  && envelope.getActiveProcessId() == 0
                  && derby.process(process) != null
                  && derby.process(process).getStatus() == ProcessStatus.SUCCESS);
      assertTrue(derby.process(process).getFinishTime() > 0);
      assertTrue(new VersionPinStore().loadOrGetActivePins(id.getId()).isEmpty());
      assertTrue(new ActionLaneStore().loadOrGetActiveLanes(id.getId()).isEmpty());
      assertFalse(new CommitReceiptStore().loadOrGetReceipt(id.getId()).isBound());
    }

    private void assertPhaseOrder(ControlPhase... expected) {
      List<ControlPhase> phases = new ArrayList<>(visited);
      int matched = 0;
      for (ControlPhase phase : phases) {
        if (phase == expected[matched]) {
          matched++;
          if (matched == expected.length) {
            return;
          }
        }
      }
      throw new AssertionError("Incomplete phase sequence: " + phases);
    }

    private void assertSuccess(long process) {
      TableProcessMeta meta = derby.process(process);
      assertEquals(ProcessStatus.SUCCESS, meta.getStatus());
      assertTrue(meta.getFinishTime() > 0);
      assertTrue(committedReceipts.contains(process));
    }

    private void await(BooleanSupplier condition) {
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
      while (!condition.getAsBoolean() && failure.get() == null && System.nanoTime() < deadline) {
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
      }
      if (failure.get() != null || !condition.getAsBoolean()) {
        throw new AssertionError(
            envelope.diagnosticSnapshot() + ", visited=" + visited, failure.get());
      }
    }

    private void stop() {
      if (scheduler != null) {
        scheduler.close();
        external.close();
        pools.close();
        scheduler = null;
      }
    }

    @Override
    public void close() {
      stop();
    }
  }
}
