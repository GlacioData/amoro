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

package org.apache.amoro.server.controlplane.commit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.api.BlockableOperation;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe.ProbeOutcome;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.formats.iceberg.controlplane.MixedCommitPublicationProbe;
import org.apache.amoro.formats.iceberg.optimizing.UnKeyedTableCommit;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.controlplane.ControlPlaneDerbyFixture;
import org.apache.amoro.server.controlplane.commit.FencedCommitCoordinator.CommitOutcome;
import org.apache.amoro.server.controlplane.persistence.ActionLaneEntry;
import org.apache.amoro.server.controlplane.persistence.ActionLaneStore;
import org.apache.amoro.server.controlplane.persistence.CommitReceiptStore;
import org.apache.amoro.server.controlplane.persistence.VersionPinStore;
import org.apache.amoro.server.persistence.NestedSqlSession;
import org.apache.amoro.server.persistence.mapper.TableBlockerMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableRuntimeMapper;
import org.apache.amoro.server.table.blocker.TableBlocker;
import org.apache.amoro.table.MixedTable;
import org.apache.iceberg.DataFile;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

class TestFencedCommitCoordinator {
  private static final long EPOCH = 7;
  private static final AtomicInteger IDS = new AtomicInteger(4_900);
  private final ControlPlaneDerbyFixture derby = new ControlPlaneDerbyFixture();
  private final CommitReceiptStore receipts = new CommitReceiptStore();
  private final VersionPinStore pins = new VersionPinStore();
  private final ActionLaneStore lanes = new ActionLaneStore();
  private final FencedCommitCoordinator coordinator =
      new FencedCommitCoordinator(receipts, pins, lanes);
  private long processId;
  private ServerTableIdentifier identifier;
  private AmoroTable<?> table;

  @BeforeEach
  void setUp() {
    processId = IDS.incrementAndGet();
    identifier = derby.createTable("commit-" + processId, EPOCH);
    table = derby.table(identifier);
    derby.createRunningProcess(id(), processId);
    receipts.bindEmpty(id(), CommitReceipt.empty(processId, EPOCH, 1), EPOCH);
    pins.addPin(id(), VersionPin.of(processId, TableActionClass.REWRITE_DATA, 41, 20, 1), EPOCH);
    lanes.registerLane(
        id(),
        new ActionLaneEntry(
            processId,
            TableActionClass.REWRITE_DATA,
            "MAJOR",
            ActionUrgency.REWRITE,
            "AMORO",
            null,
            1),
        EPOCH);
  }

  @Test
  void sealedReceiptPreventsGhostCommit() {
    assertEquals(
        CommitOutcome.SEALED_ABORTED, coordinator.sealOnDrain(id(), processId, EPOCH, token()));
    AtomicInteger commits = new AtomicInteger();
    assertEquals(
        CommitOutcome.SEALED_ABORTED,
        coordinator.commit(
            id(),
            processId,
            EPOCH,
            token(),
            table,
            () -> false,
            commits::incrementAndGet,
            CommitPublicationProbe.unsupported()));
    assertEquals(0, commits.get());
    assertEquals(CommitReceipt.State.SEALED, receipts.loadOrGetReceipt(id()).getState());
  }

  @Test
  void activeOptimizeLeaseSealsBeforeAnyNativeCall() {
    long now = System.currentTimeMillis();
    derby.write(
        TableBlockerMapper.class,
        mapper ->
            mapper.insert(
                TableBlocker.buildTableBlocker(
                    identifier.getIdentifier().buildTableIdentifier(),
                    Collections.singletonList(BlockableOperation.OPTIMIZE),
                    Collections.emptyMap(),
                    now,
                    TimeUnit.MINUTES.toMillis(5),
                    -1)));
    assertEquals(
        CommitOutcome.SEALED_ABORTED,
        coordinator.commit(
            id(),
            processId,
            EPOCH,
            token(),
            table,
            () -> false,
            () -> {
              throw new AssertionError("native commit must not run");
            },
            CommitPublicationProbe.unsupported()));
    assertEquals(CommitReceipt.State.SEALED, receipts.loadOrGetReceipt(id()).getState());
  }

  @Test
  void definitiveIcebergValidationFailureSettlesWithoutProbing() {
    org.apache.amoro.formats.iceberg.controlplane.IcebergCommitPublicationProbe classifier =
        new org.apache.amoro.formats.iceberg.controlplane.IcebergCommitPublicationProbe();
    CommitPublicationProbe probe =
        new CommitPublicationProbe() {
          @Override
          public ProbeOutcome probe(AmoroTable<?> ignored, CommitReceipt receipt) {
            throw new AssertionError("A definitive failure must not be probed");
          }

          @Override
          public boolean isDefinitelyNotPublished(Exception failure) {
            return classifier.isDefinitelyNotPublished(failure);
          }
        };
    assertEquals(
        CommitOutcome.DEFINITELY_NOT_PUBLISHED,
        coordinator.commit(
            id(),
            processId,
            EPOCH,
            token(),
            table,
            () -> false,
            () -> {
              throw new org.apache.iceberg.exceptions.ValidationException("Rejected");
            },
            probe));
    assertFinalized(ProcessStatus.FAILED, EPOCH);
    assertFalse(
        classifier.isDefinitelyNotPublished(
            new org.apache.iceberg.exceptions.CommitStateUnknownException(
                new org.apache.iceberg.exceptions.ValidationException("Unknown"))));
  }

  @Test
  void mixedHiveMoveFailureTerminatesWithoutProbing() {
    RewriteStageTask task = mock(RewriteStageTask.class);
    when(task.getOutput()).thenReturn(new RewriteFilesOutput(null, null, Collections.emptyMap()));
    MixedTable mixedTable = mock(MixedTable.class);
    when(mixedTable.id()).thenReturn(identifier.getIdentifier());
    UnKeyedTableCommit committer =
        new UnKeyedTableCommit(41L, mixedTable, Collections.singletonList(task)) {
          @Override
          protected List<DataFile> moveFile2HiveIfNeed() {
            throw new UncheckedIOException(new IOException("HMS unavailable"));
          }
        };
    MixedCommitPublicationProbe classifier = new MixedCommitPublicationProbe();
    AtomicInteger probes = new AtomicInteger();
    CommitPublicationProbe probe =
        new CommitPublicationProbe() {
          @Override
          public ProbeOutcome probe(AmoroTable<?> target, CommitReceipt receipt) {
            probes.incrementAndGet();
            return ProbeOutcome.INDETERMINATE;
          }

          @Override
          public boolean isDefinitelyNotPublished(Exception failure) {
            return classifier.isDefinitelyNotPublished(failure);
          }
        };
    assertEquals(
        CommitOutcome.DEFINITELY_NOT_PUBLISHED,
        coordinator.commit(id(), processId, EPOCH, token(), table, () -> false, committer, probe));
    assertEquals(0, probes.get());
    assertTrue(derby.process(processId).getFailMessage().contains("HMS unavailable"));
    assertFinalized(ProcessStatus.FAILED, EPOCH);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void publicationAndTerminalProjectionRollBackTogether(boolean detachedDuringPublish) {
    IllegalStateException failure = new IllegalStateException("terminal write interrupted");
    org.junit.jupiter.api.Assertions.assertThrows(
        IllegalStateException.class,
        () ->
            coordinator.commit(
                id(),
                processId,
                EPOCH,
                token(),
                table,
                () -> false,
                () -> {
                  if (detachedDuringPublish) {
                    coordinator.forget(id());
                  }
                },
                CommitPublicationProbe.unsupported(),
                (session, status, reason) -> {
                  throw failure;
                }));
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertEquals(CommitReceipt.State.IN_FLIGHT, receipts.loadOrGetReceipt(id()).getState());
    assertEquals(1, pins.loadOrGetActivePins(id()).size());
    assertEquals(1, lanes.loadOrGetActiveLanes(id()).size());
    AtomicInteger loads = new AtomicInteger();
    AtomicInteger probes = new AtomicInteger();
    assertEquals(
        detachedDuringPublish ? CommitOutcome.RECONCILED_PUBLISHED : CommitOutcome.COMMITTED,
        coordinator.reconcileInFlightCommit(
            id(),
            processId,
            EPOCH,
            intent -> {
              loads.incrementAndGet();
              return table;
            },
            (target, receipt) -> {
              probes.incrementAndGet();
              return ProbeOutcome.PUBLISHED;
            },
            () -> false,
            null,
            null));
    assertEquals(detachedDuringPublish ? 1 : 0, loads.get());
    assertEquals(detachedDuringPublish ? 1 : 0, probes.get());
    assertFinalized(ProcessStatus.SUCCESS, EPOCH);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void deterministicFailurePersistsOriginalStackTraceAfterOptionalRollback(boolean rollback) {
    IllegalStateException conflict = new IllegalStateException("Paimon native file conflict");
    java.util.function.Supplier<CommitOutcome> commit =
        () ->
            coordinator.commit(
                id(),
                processId,
                EPOCH,
                token(),
                table,
                () -> false,
                () -> {
                  throw OptimizingCommitException.beforePublication(
                      "Paimon COMPACT rejected", conflict);
                },
                (target, receipt) -> {
                  throw new AssertionError("A definitive commit failure should settle directly");
                },
                rollback
                    ? (session, status, reason) -> {
                      throw new IllegalStateException("terminal transaction rolled back");
                    }
                    : null);
    if (rollback) {
      assertThrows(IllegalStateException.class, commit::get);
      assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
      assertEquals(CommitReceipt.State.IN_FLIGHT, receipts.loadOrGetReceipt(id()).getState());
      assertEquals(
          CommitOutcome.DEFINITELY_NOT_PUBLISHED,
          coordinator.reconcileInFlightCommit(
              id(), processId, EPOCH, table, (target, receipt) -> ProbeOutcome.INDETERMINATE));
    } else {
      assertEquals(CommitOutcome.DEFINITELY_NOT_PUBLISHED, commit.get());
    }
    assertFinalized(ProcessStatus.FAILED, EPOCH);
    String message = derby.process(processId).getFailMessage();
    assertTrue(message.startsWith("Commit publication ruled out: "));
    assertTrue(
        message.contains(
            "Caused by: java.lang.IllegalStateException: Paimon native file conflict"));
    assertTrue(
        message.contains(
            "TestFencedCommitCoordinator.deterministicFailurePersistsOriginalStackTrace"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void probesBeforeApplyingTheExactInFlightDeadline(boolean published) {
    long startedAt = 1_000L;
    long timeout = 50L;
    long deadline = startedAt + timeout;
    AtomicLong now = new AtomicLong(deadline - 1L);
    AtomicInteger probes = new AtomicInteger();
    FencedCommitCoordinator bounded =
        new FencedCommitCoordinator(receipts, pins, lanes, now::get, timeout);
    receipts.markInFlight(id(), processId, EPOCH, token(), startedAt, EPOCH);
    CommitPublicationProbe probe =
        (target, receipt) -> {
          assertEquals(startedAt, receipt.getUpdatedAt());
          int attempt = probes.incrementAndGet();
          if (published && attempt == 2) {
            return ProbeOutcome.PUBLISHED;
          }
          if (attempt == 2) {
            throw new IllegalStateException("catalog unavailable at the deadline");
          }
          return ProbeOutcome.INDETERMINATE;
        };

    assertEquals(
        CommitOutcome.INDETERMINATE_RETRY,
        bounded.reconcileInFlightCommit(id(), processId, EPOCH, table, probe));
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertEquals(CommitReceipt.State.IN_FLIGHT, receipts.loadOrGetReceipt(id()).getState());
    assertEquals(1, pins.loadOrGetActivePins(id()).size());
    assertEquals(1, lanes.loadOrGetActiveLanes(id()).size());

    now.set(deadline);
    assertEquals(
        published ? CommitOutcome.RECONCILED_PUBLISHED : CommitOutcome.RECONCILED_NOT_PUBLISHED,
        bounded.reconcileInFlightCommit(id(), processId, EPOCH, table, probe));
    assertEquals(2, probes.get());
    assertFinalized(published ? ProcessStatus.SUCCESS : ProcessStatus.FAILED, EPOCH);
    if (!published) {
      assertEquals(
          "In-flight commit reconciliation timed out after 50 ms without observed publication",
          derby.process(processId).getFailMessage());
    }
  }

  @Test
  void exceptionRetainsRunningProcessAndRecoversPublishedUnderNewEpoch() {
    assertEquals(
        CommitOutcome.INDETERMINATE_RETRY,
        coordinator.commit(
            id(),
            processId,
            EPOCH,
            token(),
            table,
            () -> false,
            () -> {
              assertFalse(NestedSqlSession.hasActiveSession());
              assertEquals(
                  CommitReceipt.State.IN_FLIGHT, receipts.loadOrGetReceipt(id()).getState());
              throw new IllegalStateException("lost native response");
            },
            (target, receipt) -> ProbeOutcome.INDETERMINATE));
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertEquals(0, derby.process(processId).getFinishTime());
    assertEquals(1, pins.loadOrGetActivePins(id()).size());
    assertEquals(
        CommitOutcome.RECONCILE_REQUIRED, coordinator.sealOnDrain(id(), processId, EPOCH, token()));
    derby.write(
        TableRuntimeMapper.class, mapper -> mapper.updateShardEpochIfMatch(id(), EPOCH, EPOCH + 1));
    assertThrows(
        RuntimeStateConflictException.class,
        () ->
            coordinator.reconcileInFlightCommit(
                id(), processId, EPOCH, table, (target, receipt) -> ProbeOutcome.PUBLISHED));
    FencedCommitCoordinator recovered =
        new FencedCommitCoordinator(
            new CommitReceiptStore(), new VersionPinStore(), new ActionLaneStore());
    assertEquals(
        CommitOutcome.RECONCILED_PUBLISHED,
        recovered.reconcileInFlightCommit(
            id(),
            processId,
            EPOCH + 1,
            table,
            (target, receipt) -> {
              assertEquals(EPOCH, receipt.getShardEpoch());
              assertEquals(token(), receipt.getCommitToken());
              assertFalse(NestedSqlSession.hasActiveSession());
              return ProbeOutcome.PUBLISHED;
            }));
    assertFinalized(ProcessStatus.SUCCESS, EPOCH + 1);
  }

  @Test
  void shardHandoffDuringRecoveryPreparationFencesOutTheOldReplay() {
    receipts.markInFlight(id(), processId, EPOCH, token(), System.currentTimeMillis(), EPOCH);
    AtomicInteger nativeAttempts = new AtomicInteger();
    assertThrows(
        RuntimeStateConflictException.class,
        () ->
            coordinator.reconcileInFlightCommit(
                id(),
                processId,
                EPOCH,
                receipt -> table,
                CommitPublicationProbe.unsupported(),
                () -> false,
                (target, receipt) -> {
                  assertEquals(token(), receipt.getCommitToken());
                  derby.write(
                      TableRuntimeMapper.class,
                      mapper -> mapper.updateShardEpochIfMatch(id(), EPOCH, EPOCH + 1));
                  return Optional.of(nativeAttempts::incrementAndGet);
                },
                null));
    assertEquals(0, nativeAttempts.get());
    assertEquals(CommitReceipt.State.IN_FLIGHT, receipts.loadOrGetReceipt(id()).getState());
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertEquals(
        CommitOutcome.RECONCILED_PUBLISHED,
        coordinator.reconcileInFlightCommit(
            id(), processId, EPOCH + 1, table, (target, receipt) -> ProbeOutcome.PUBLISHED));
    assertFinalized(ProcessStatus.SUCCESS, EPOCH + 1);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void durableCancellationResolvesOnlyAfterCheckingPublication(boolean published) {
    receipts.markInFlight(id(), processId, EPOCH, token(), System.currentTimeMillis(), EPOCH);
    long version = derby.process(processId).getStateVersion();
    derby.write(
        TableProcessMapper.class,
        mapper ->
            assertEquals(
                1,
                mapper.updateProcessIfVersion(
                    id(),
                    processId,
                    "",
                    ProcessStatus.CANCELED,
                    "committing",
                    0,
                    System.currentTimeMillis(),
                    "User canceled",
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    version)));
    assertEquals(
        published ? CommitOutcome.RECONCILED_PUBLISHED : CommitOutcome.RECONCILED_NOT_PUBLISHED,
        coordinator.reconcileInFlightCommit(
            id(),
            processId,
            EPOCH,
            table,
            (target, receipt) -> published ? ProbeOutcome.PUBLISHED : ProbeOutcome.INDETERMINATE));
    assertFinalized(published ? ProcessStatus.SUCCESS : ProcessStatus.CLOSED, EPOCH);
  }

  @Test
  void probesForDefinitiveNonPublicationBeforeReleasingPin() {
    assertEquals(
        CommitOutcome.RECONCILED_NOT_PUBLISHED,
        coordinator.commit(
            id(),
            processId,
            EPOCH,
            token(),
            table,
            () -> false,
            () -> {
              throw new IllegalStateException("rejected by storage");
            },
            (target, receipt) -> ProbeOutcome.NOT_PUBLISHED));
    assertFinalized(ProcessStatus.FAILED, EPOCH);
  }

  @Test
  void rollsBackTheEntireFinalizationAfterAnInjectedWriteFailure() {
    AtomicBoolean fail = new AtomicBoolean(true);
    VersionPinStore failingPins =
        new VersionPinStore() {
          @Override
          public void removePin(long tableId, long pid, Long expectedShardEpoch) {
            if (fail.getAndSet(false)) {
              throw new IllegalStateException("injected unpin failure after process update");
            }
            super.removePin(tableId, pid, expectedShardEpoch);
          }
        };
    FencedCommitCoordinator coordinator = new FencedCommitCoordinator(receipts, failingPins, lanes);
    AtomicInteger calls = new AtomicInteger();
    assertThrows(
        IllegalStateException.class,
        () ->
            coordinator.commit(
                id(),
                processId,
                EPOCH,
                token(),
                table,
                () -> false,
                calls::incrementAndGet,
                CommitPublicationProbe.unsupported()));
    assertEquals(1, calls.get());
    assertEquals(
        CommitReceipt.State.IN_FLIGHT, new CommitReceiptStore().loadOrGetReceipt(id()).getState());
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertEquals(0, derby.process(processId).getFinishTime());
    assertEquals(1, pins.loadOrGetActivePins(id()).size());
    assertEquals(1, lanes.loadOrGetActiveLanes(id()).size());
    FencedCommitCoordinator restarted =
        new FencedCommitCoordinator(new CommitReceiptStore(), pins, lanes);
    assertEquals(
        CommitOutcome.RECONCILED_PUBLISHED,
        restarted.reconcileInFlightCommit(
            id(), processId, EPOCH, table, (target, receipt) -> ProbeOutcome.PUBLISHED));
    assertFinalized(ProcessStatus.SUCCESS, EPOCH);
  }

  @Test
  void drainDuringPublicationKeepsTheReceiptUntilNativeCommitFinishes() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    try {
      Future<CommitOutcome> result =
          executor.submit(
              () ->
                  coordinator.commit(
                      id(),
                      processId,
                      EPOCH,
                      token(),
                      table,
                      () -> false,
                      () -> {
                        entered.countDown();
                        try {
                          assertTrue(release.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                          Thread.currentThread().interrupt();
                          throw new AssertionError(interrupted);
                        }
                      },
                      CommitPublicationProbe.unsupported()));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      assertEquals(
          CommitOutcome.RECONCILE_REQUIRED,
          coordinator.sealOnDrain(id(), processId, EPOCH, token()));
      assertEquals(
          CommitOutcome.CONCURRENT_PUBLISH_RETRY,
          coordinator.reconcileInFlightCommit(
              id(),
              processId,
              EPOCH,
              table,
              (target, receipt) -> {
                throw new AssertionError("publication still active");
              }));
      release.countDown();
      assertEquals(CommitOutcome.COMMITTED, result.get(10, TimeUnit.SECONDS));
      assertFinalized(ProcessStatus.SUCCESS, EPOCH);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void contentionBeforeMarkInFlightLeavesTheReceiptEmptyUntilTheOwnerPublishes() throws Exception {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    CountDownLatch admitted = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger writes = new AtomicInteger();
    try {
      Future<CommitOutcome> owner =
          executor.submit(
              () ->
                  coordinator.commit(
                      id(),
                      processId,
                      EPOCH,
                      token(),
                      table,
                      () -> {
                        admitted.countDown();
                        try {
                          assertTrue(release.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException failure) {
                          Thread.currentThread().interrupt();
                          throw new AssertionError(failure);
                        }
                        return false;
                      },
                      writes::incrementAndGet,
                      CommitPublicationProbe.unsupported()));
      assertTrue(admitted.await(10, TimeUnit.SECONDS));
      assertEquals(CommitReceipt.State.EMPTY, receipts.loadOrGetReceipt(id()).getState());
      assertEquals(
          CommitOutcome.CONCURRENT_PUBLISH_RETRY,
          coordinator.commit(
              id(),
              processId,
              EPOCH,
              token(),
              table,
              () -> false,
              writes::incrementAndGet,
              CommitPublicationProbe.unsupported()));
      assertEquals(0, writes.get());
      release.countDown();
      assertEquals(CommitOutcome.COMMITTED, owner.get(10, TimeUnit.SECONDS));
      assertEquals(1, writes.get());
      assertFinalized(ProcessStatus.SUCCESS, EPOCH);
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void fatalErrorsFromCommitAndProbeLeaveInFlightForTheNextOwner(boolean failInProbe) {
    OutOfMemoryError fatal = new OutOfMemoryError("fault injection");
    assertSame(
        fatal,
        assertThrows(
            OutOfMemoryError.class,
            () ->
                coordinator.commit(
                    id(),
                    processId,
                    EPOCH,
                    token(),
                    table,
                    () -> false,
                    () -> {
                      if (failInProbe) {
                        throw new IllegalStateException("publication uncertain");
                      }
                      throw fatal;
                    },
                    (target, receipt) -> {
                      throw fatal;
                    })));
    assertEquals(CommitReceipt.State.IN_FLIGHT, receipts.loadOrGetReceipt(id()).getState());
    assertEquals(ProcessStatus.RUNNING, derby.process(processId).getStatus());
    assertEquals(
        CommitOutcome.RECONCILED_PUBLISHED,
        coordinator.reconcileInFlightCommit(
            id(), processId, EPOCH, table, (target, receipt) -> ProbeOutcome.PUBLISHED));
    assertFinalized(ProcessStatus.SUCCESS, EPOCH);
  }

  private void assertFinalized(ProcessStatus status, long epoch) {
    assertEquals(status, derby.process(processId).getStatus());
    assertTrue(derby.process(processId).getFinishTime() > 0);
    assertTrue(new VersionPinStore().loadOrGetActivePins(id()).isEmpty());
    assertTrue(new ActionLaneStore().loadOrGetActiveLanes(id()).isEmpty());
    assertFalse(new CommitReceiptStore().loadOrGetReceipt(id()).isBound());
    assertThrows(
        IllegalStateException.class,
        () ->
            new CommitReceiptStore()
                .bindEmpty(id(), CommitReceipt.empty(processId, epoch, 2), epoch));
  }

  private long id() {
    return identifier.getId();
  }

  private String token() {
    return CommitReceipt.defaultCommitToken(processId);
  }
}
