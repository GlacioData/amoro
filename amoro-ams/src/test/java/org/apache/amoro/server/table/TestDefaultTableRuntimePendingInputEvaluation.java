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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.BasicTableTestHelper;
import org.apache.amoro.TableFormat;
import org.apache.amoro.catalog.BasicCatalogTestHelper;
import org.apache.amoro.formats.paimon.optimizing.PaimonPendingInput;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.optimizing.plan.AbstractOptimizingEvaluator;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.server.optimizing.OptimizingProcess;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.table.health.TableHealthComponent;
import org.apache.amoro.table.health.TableHealthDetails;
import org.apache.amoro.table.health.TableHealthStructure;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class TestDefaultTableRuntimePendingInputEvaluation extends AMSTableTestBase {

  private static final int MAX_PENDING_PARTITIONS = 7;
  private DefaultTableRuntime isolatedRuntime;

  public TestDefaultTableRuntimePendingInputEvaluation() {
    super(
        new BasicCatalogTestHelper(TableFormat.ICEBERG),
        new BasicTableTestHelper(true, false),
        true);
  }

  @Before
  public void isolateRuntimeFromControlPlane() {
    DefaultTableRuntime managed = super.getDefaultTableRuntime(serverTableIdentifier().getId());
    // Wait for the startup evaluation triggered by exploreTableRuntimes() to settle before
    // detaching so background mailbox work cannot race with direct DefaultTableRuntimeStore tests.
    managed.requestManagedEvaluationAndAwait(5_000L);
    optimizingService().controlPlane().detach(managed);
    DefaultTableRuntimeStore store = (DefaultTableRuntimeStore) managed.store();
    store.setRuntimeHandler(null);
    isolatedRuntime = new DefaultTableRuntime(store, managed::loadTable);
    isolatedRuntime.completeEmptyProcess();
  }

  @After
  public void clearIsolatedRuntime() {
    isolatedRuntime = null;
  }

  @Override
  protected DefaultTableRuntime getDefaultTableRuntime(long tableId) {
    if (isolatedRuntime != null
        && serverTableIdentifier() != null
        && tableId == serverTableIdentifier().getId()) {
      return isolatedRuntime;
    }
    return super.getDefaultTableRuntime(tableId);
  }

  @Test
  public void testPaimonRefreshAndHistoricalBuildShareBoundedScanBudget() throws Exception {
    DefaultTableRuntime runtime = paimonRuntime();
    runtime.completeEmptyProcess();
    AmoroTable<?> table = mock(AmoroTable.class);
    java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
    java.util.concurrent.CountDownLatch release = new java.util.concurrent.CountDownLatch(1);
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenAnswer(
            invocation -> {
              entered.countDown();
              Assert.assertTrue(release.await(10, java.util.concurrent.TimeUnit.SECONDS));
              return Optional.empty();
            });
    java.util.concurrent.CompletableFuture<Boolean> scan =
        java.util.concurrent.CompletableFuture.supplyAsync(
            () -> runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    try {
      Assert.assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
      Assert.assertFalse(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
      Assert.assertFalse(
          runtime.runHealthComparison(() -> Assert.fail("Overlapping health scans")));
    } finally {
      release.countDown();
    }
    scan.get(10, java.util.concurrent.TimeUnit.SECONDS);
    Assert.assertTrue(runtime.runHealthComparison(() -> {}));
    verify(table, org.mockito.Mockito.times(1)).evaluatePendingInput(any(), anyInt());
  }

  @Test
  public void testEvaluatePendingInputReceivesConfiguredMaxPendingPartitions() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    AbstractOptimizingEvaluator.PendingInput pendingInput =
        new AbstractOptimizingEvaluator.PendingInput();
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(pendingInput, true)));

    boolean optimizingNeeded =
        runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS);

    Assert.assertTrue(optimizingNeeded);
    Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
    verify(table).evaluatePendingInput(any(), eq(MAX_PENDING_PARTITIONS));
  }

  @Test
  public void testEvaluatePendingInputFalseKeepsRuntimeIdle() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    AbstractOptimizingEvaluator.PendingInput pendingInput =
        new AbstractOptimizingEvaluator.PendingInput();
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(pendingInput, false)));

    boolean optimizingNeeded =
        runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS);

    Assert.assertFalse(optimizingNeeded);
    Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
    verify(table).evaluatePendingInput(any(), eq(MAX_PENDING_PARTITIONS));
  }

  @Test
  public void testRefreshablePendingEvaluationReplacesLegacySameSnapshotMarker() {
    DefaultTableRuntime runtime = paimonRuntime();
    PaimonPendingInput legacyPendingInput = new PaimonPendingInput();
    runtime.setPendingInput(legacyPendingInput);
    Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
    Assert.assertEquals(runtime.getCurrentSnapshotId(), runtime.getLastOptimizedSnapshotId());
    Assert.assertEquals(
        runtime.getCurrentChangeSnapshotId(), runtime.getLastOptimizedChangeSnapshotId());
    Assert.assertFalse(
        legacyPendingInput.canPlanWithoutSnapshotChange(runtime, System.currentTimeMillis()));

    PaimonPendingInput refreshedPendingInput = new PaimonPendingInput();
    refreshedPendingInput.setSameSnapshotPlanningPending(true);
    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.supportsPendingInputRefresh()).thenReturn(true);
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(
            Optional.of(
                new PendingInputResult(refreshedPendingInput, refreshedPendingInput, true, null)));

    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));

    Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
    Assert.assertTrue(
        runtime
            .getPendingInput()
            .canPlanWithoutSnapshotChange(runtime, System.currentTimeMillis()));
  }

  @Test
  public void testRefreshableUnsupportedEvaluationClearsSameSnapshotMarker() {
    DefaultTableRuntime runtime = paimonRuntime();
    PaimonPendingInput pendingInput = new PaimonPendingInput();
    pendingInput.setSameSnapshotPlanningPending(true);
    runtime.setPendingInput(pendingInput);
    Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
    Assert.assertEquals(runtime.getCurrentSnapshotId(), runtime.getLastOptimizedSnapshotId());
    Assert.assertEquals(
        runtime.getCurrentChangeSnapshotId(), runtime.getLastOptimizedChangeSnapshotId());
    Assert.assertTrue(
        pendingInput.canPlanWithoutSnapshotChange(runtime, System.currentTimeMillis()));

    PaimonPendingInput unsupportedPendingInput = new PaimonPendingInput();
    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.supportsPendingInputRefresh()).thenReturn(true);
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(
            Optional.of(
                new PendingInputResult(
                    unsupportedPendingInput, unsupportedPendingInput, false, null)));

    Assert.assertFalse(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));

    Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
    Assert.assertFalse(
        runtime
            .getPendingInput()
            .canPlanWithoutSnapshotChange(runtime, System.currentTimeMillis()));
  }

  @Test
  public void testDisabledSummaryEvaluationClearsPendingSummary() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    seedPendingSummary(runtime);

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(disabledProperties(true));
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(
            Optional.of(
                new PendingInputResult(new AbstractOptimizingEvaluator.PendingInput(), false)));

    runtime.refresh(table);
    Assert.assertFalse(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));

    assertPendingSummaryCleared();
    verify(table).evaluatePendingInput(any(), eq(MAX_PENDING_PARTITIONS));
  }

  @Test
  public void testDisabledSummaryWithoutEvaluationStillClearsPendingSummary() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    seedPendingSummary(runtime);

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(disabledProperties(false));

    runtime.refresh(table);
    Assert.assertFalse(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));

    assertPendingSummaryCleared();
    verify(table, never()).evaluatePendingInput(any(), anyInt());
  }

  @Test
  public void testDisabledEmptyEvaluationClearsPendingSummary() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    seedPendingSummary(runtime);

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(disabledProperties(true));
    when(table.evaluatePendingInput(any(), anyInt())).thenReturn(Optional.empty());

    runtime.refresh(table);
    Assert.assertFalse(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));

    assertPendingSummaryCleared();
  }

  @Test
  public void testLegacySummaryUpdateClearsStaleHealthDetails() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();
    publishAnalysis(runtime, analysisKey(9L));
    runtime.completeEmptyProcess();

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(
            Optional.of(
                new PendingInputResult(new AbstractOptimizingEvaluator.PendingInput(), false)));

    Assert.assertFalse(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));

    Assert.assertNull(
        tableManager()
            .getTableRuntimeMata(serverTableIdentifier())
            .getTableSummary()
            .getHealthDetails());
  }

  @Test
  public void testAnalysisSlotIsKeyCheckedAndConsumedOnce() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();

    TableAnalysisKey key = analysisKey(10L);
    FormatTableAnalysis analysis = analysis(key, new AbstractOptimizingEvaluator.PendingInput());
    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.currentAnalysisKey(any())).thenReturn(Optional.of(key));
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(analysis.pendingInput(), true, analysis)));

    runtime.refresh(table);
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    Assert.assertEquals(Optional.of(key), runtime.getCurrentAnalysisKey());
    Assert.assertSame(analysis, runtime.takeTableAnalysis(key).orElse(null));
    Assert.assertFalse(runtime.takeTableAnalysis(key).isPresent());
  }

  @Test
  public void testEmptyPlanDoesNotReevaluateDeterministicSameKey() {
    DefaultTableRuntime runtime = paimonRuntime();
    runtime.completeEmptyProcess();
    TableAnalysisKey key = analysisKey(11L, TableFormat.PAIMON);
    FormatTableAnalysis analysis = analysis(key, new AbstractOptimizingEvaluator.PendingInput());
    PaimonPendingInput optimizingPendingInput = new PaimonPendingInput();
    optimizingPendingInput.setSameSnapshotPlanningPending(true);

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.currentAnalysisKey(any())).thenReturn(Optional.of(key));
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(
            Optional.of(
                new PendingInputResult(
                    analysis.pendingInput(), optimizingPendingInput, true, analysis)));

    runtime.refresh(table);
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    Assert.assertTrue(
        runtime
            .getPendingInput()
            .canPlanWithoutSnapshotChange(runtime, System.currentTimeMillis()));
    runtime.completeEmptyProcess();
    Assert.assertFalse(
        runtime
            .getPendingInput()
            .canPlanWithoutSnapshotChange(runtime, System.currentTimeMillis()));
    runtime.refresh(table);

    Assert.assertFalse(runtime.shouldEvaluateCurrentPlanningAnalysis());
    verify(table).evaluatePendingInput(any(), eq(MAX_PENDING_PARTITIONS));
  }

  @Test
  public void testTimerPlanningKeyWakesSameSnapshotOnceAfterEmptyPlan() {
    DefaultTableRuntime runtime = paimonRuntime();
    runtime.completeEmptyProcess();
    TableAnalysisKey before = analysisKey(11L, TableFormat.PAIMON);
    TableAnalysisKey due =
        new TableAnalysisKey(
            before.getTableId(),
            TableFormat.PAIMON,
            before.getSnapshotId(),
            before.getChangeSnapshotId(),
            before.getSchemaId(),
            "timer-due-fingerprint",
            before.getFormulaVersion(),
            before.getSuccessfulOptimizationBaselineId(),
            before.getSuccessfulOptimizationBaselineTimeMillis());
    java.util.concurrent.atomic.AtomicReference<TableAnalysisKey> clockKey =
        new java.util.concurrent.atomic.AtomicReference<>(before);
    AmoroTable<?> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.supportsPendingInputRefresh()).thenReturn(true);
    when(table.currentAnalysisKey(any())).thenAnswer(ignored -> Optional.of(clockKey.get()));
    when(table.evaluatePendingInput(any(), anyInt(), org.mockito.ArgumentMatchers.anyBoolean()))
        .thenCallRealMethod();
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenAnswer(
            ignored -> {
              FormatTableAnalysis facts =
                  analysis(clockKey.get(), new AbstractOptimizingEvaluator.PendingInput());
              PaimonPendingInput pending = new PaimonPendingInput();
              pending.setSameSnapshotPlanningPending(true);
              return Optional.of(
                  new PendingInputResult(facts.pendingInput(), pending, true, facts));
            });
    TableService service = mock(TableService.class);
    org.mockito.Mockito.doReturn(table).when(service).loadTable(any());
    org.apache.amoro.server.scheduler.inline.TableRuntimeRefreshExecutor refresh =
        new org.apache.amoro.server.scheduler.inline.TableRuntimeRefreshExecutor(
            service, 1, 60000, MAX_PENDING_PARTITIONS);
    try {
      refresh.execute(runtime);
      Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      runtime.completeEmptyProcess();
      refresh.execute(runtime);
      Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      // The format's real clock-to-key transition is covered by TestPaimonHealthFingerprint.
      // This layer proves persisted empty-plan consumption and the unchanged-snapshot wakeup.
      clockKey.set(due);
      refresh.execute(runtime);
      Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
      Assert.assertTrue(runtime.getPendingInput().canPlanWithoutSnapshotChange(runtime, 0));
      runtime.completeEmptyProcess();
      refresh.execute(runtime);
      Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
      Assert.assertFalse(runtime.shouldEvaluateCurrentPlanningAnalysis());
      verify(table, org.mockito.Mockito.times(2))
          .evaluatePendingInput(any(), eq(MAX_PENDING_PARTITIONS));
    } finally {
      refresh.gracefulShutdown();
    }
  }

  @Test
  public void testMismatchedTakeStillConsumesAnalysis() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();

    TableAnalysisKey key = analysisKey(12L);
    FormatTableAnalysis analysis = analysis(key, new AbstractOptimizingEvaluator.PendingInput());
    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.currentAnalysisKey(any())).thenReturn(Optional.of(key));
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(analysis.pendingInput(), true, analysis)));

    runtime.refresh(table);
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));

    Assert.assertFalse(runtime.takeTableAnalysis(analysisKey(13L)).isPresent());
    Assert.assertFalse(runtime.takeTableAnalysis(key).isPresent());
  }

  @Test
  public void testDueDemandPublishedDuringPlanningSurvivesOldEmptyPlan() {
    DefaultTableRuntime runtime = paimonRuntime();
    runtime.completeEmptyProcess();
    TableAnalysisKey before = analysisKey(11L, TableFormat.PAIMON);
    TableAnalysisKey due =
        new TableAnalysisKey(
            before.getTableId(),
            before.getTableFormat(),
            before.getSnapshotId(),
            before.getChangeSnapshotId(),
            before.getSchemaId(),
            "due-during-planning",
            before.getFormulaVersion(),
            before.getSuccessfulOptimizationBaselineId(),
            before.getSuccessfulOptimizationBaselineTimeMillis());
    java.util.concurrent.atomic.AtomicReference<TableAnalysisKey> clockKey =
        new java.util.concurrent.atomic.AtomicReference<>(before);
    java.util.concurrent.atomic.AtomicBoolean failNextScan =
        new java.util.concurrent.atomic.AtomicBoolean();
    AmoroTable<?> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.supportsPendingInputRefresh()).thenReturn(true);
    when(table.currentAnalysisKey(any())).thenAnswer(ignored -> Optional.of(clockKey.get()));
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenAnswer(
            ignored -> {
              if (failNextScan.getAndSet(false)) {
                throw new IllegalStateException("Injected pending scan failure");
              }
              AbstractOptimizingEvaluator.PendingInput healthy =
                  new AbstractOptimizingEvaluator.PendingInput() {
                    @Override
                    public int getHealthScore() {
                      return 22;
                    }
                  };
              FormatTableAnalysis facts = analysis(clockKey.get(), healthy);
              PaimonPendingInput pending = new PaimonPendingInput();
              pending.setSameSnapshotPlanningPending(true);
              return Optional.of(
                  new PendingInputResult(facts.pendingInput(), pending, true, facts));
            });
    runtime.refresh(table);
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    runtime.beginPlanning();
    clockKey.set(due);
    runtime.refresh(table);
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    Assert.assertEquals(OptimizingStatus.PLANNING, runtime.getOptimizingStatus());
    Assert.assertEquals(
        due.encoded(),
        runtime.getRuntimeHealthSnapshot().get().getHealthDetails().getEvaluationKey());
    Assert.assertFalse(runtime.shouldEvaluateCurrentPlanningAnalysis());

    runtime.completeEmptyProcess();
    runtime.setLastPlanTime(System.currentTimeMillis());
    runtime.refresh(table);
    Assert.assertTrue(runtime.shouldEvaluateCurrentPlanningAnalysis());
    failNextScan.set(true);
    Assert.assertThrows(
        IllegalStateException.class,
        () -> runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    Assert.assertFalse(runtime.shouldEvaluateCurrentPlanningAnalysis());
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
    Assert.assertTrue(runtime.getPendingInput().canPlanWithoutSnapshotChange(runtime, 0));
    runtime.completeEmptyProcess();
    runtime.refresh(table);
    Assert.assertFalse(runtime.shouldEvaluateCurrentPlanningAnalysis());
  }

  @Test
  public void testKeyTransitionDuringEvaluationDoesNotConsumeUnpublishedDemand() {
    DefaultTableRuntime runtime = paimonRuntime();
    runtime.completeEmptyProcess();
    TableAnalysisKey before = analysisKey(11L, TableFormat.PAIMON);
    TableAnalysisKey due =
        new TableAnalysisKey(
            before.getTableId(),
            before.getTableFormat(),
            before.getSnapshotId(),
            before.getChangeSnapshotId(),
            before.getSchemaId(),
            "due",
            before.getFormulaVersion(),
            before.getSuccessfulOptimizationBaselineId(),
            before.getSuccessfulOptimizationBaselineTimeMillis());
    java.util.concurrent.atomic.AtomicReference<TableAnalysisKey> current =
        new java.util.concurrent.atomic.AtomicReference<>(before);
    AmoroTable<?> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.supportsPendingInputRefresh()).thenReturn(true);
    when(table.currentAnalysisKey(any())).thenAnswer(ignored -> Optional.of(current.get()));
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenAnswer(
            ignored -> {
              // Force the exact interleaving: preflight old, captured result new, recheck new.
              current.set(due);
              FormatTableAnalysis facts =
                  analysis(due, new AbstractOptimizingEvaluator.PendingInput());
              PaimonPendingInput pending = new PaimonPendingInput();
              pending.setSameSnapshotPlanningPending(true);
              return Optional.of(
                  new PendingInputResult(facts.pendingInput(), pending, true, facts));
            });
    runtime.refresh(table);
    Assert.assertFalse(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
    Assert.assertEquals(Optional.of(due), runtime.getCurrentAnalysisKey());
    Assert.assertTrue(runtime.shouldEvaluateCurrentPlanningAnalysis());
    Assert.assertFalse(runtime.takeTableAnalysis(due).isPresent());
    runtime.refresh(table);
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
    runtime.completeEmptyProcess();
    runtime.refresh(table);
    Assert.assertFalse(runtime.shouldEvaluateCurrentPlanningAnalysis());
  }

  @Test
  public void testBeginPlanningDoesNotClearAnalysisSlot() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();

    TableAnalysisKey key = analysisKey(20L);
    FormatTableAnalysis analysis = analysis(key, new AbstractOptimizingEvaluator.PendingInput());
    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.currentAnalysisKey(any())).thenReturn(Optional.of(key));
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(analysis.pendingInput(), true, analysis)));

    runtime.refresh(table);
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    runtime.beginPlanning();

    Assert.assertSame(analysis, runtime.takeTableAnalysis(key).orElse(null));
  }

  @Test
  public void testCurrentOnlySummaryWriteRejectsStaleAnalysis() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    TableAnalysisKey oldKey = analysisKey(30L);
    TableAnalysisKey currentKey = analysisKey(31L);
    FormatTableAnalysis stale = analysis(oldKey, new AbstractOptimizingEvaluator.PendingInput());

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.currentAnalysisKey(any())).thenReturn(Optional.of(currentKey));
    runtime.refresh(table);

    Assert.assertFalse(runtime.updateTableSummaryIfCurrent(stale));
    Assert.assertNull(
        tableManager()
            .getTableRuntimeMata(serverTableIdentifier())
            .getTableSummary()
            .getHealthDetails());
  }

  @Test
  public void testPlannerFallbackRechecksMetadataKeyBeforeSummaryWrite() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    TableAnalysisKey scannedKey = analysisKey(32L);
    TableAnalysisKey advancedKey = analysisKey(33L);
    FormatTableAnalysis fallback =
        analysis(scannedKey, new AbstractOptimizingEvaluator.PendingInput());

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.currentAnalysisKey(any()))
        .thenReturn(Optional.of(scannedKey), Optional.of(advancedKey));

    runtime.refresh(table);

    Assert.assertFalse(runtime.updateTableSummaryIfCurrent(table, fallback));
    Assert.assertEquals(Optional.of(advancedKey), runtime.getCurrentAnalysisKey());
    Assert.assertNull(
        tableManager()
            .getTableRuntimeMata(serverTableIdentifier())
            .getTableSummary()
            .getHealthDetails());
  }

  @Test
  public void testNonIdleEmptyEvaluationKeepsAdaptiveDemand() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();

    @SuppressWarnings("unchecked")
    AmoroTable<Object> pendingTable = mock(AmoroTable.class);
    when(pendingTable.evaluatePendingInput(any(), anyInt()))
        .thenReturn(
            Optional.of(
                new PendingInputResult(new AbstractOptimizingEvaluator.PendingInput(), true)));
    Assert.assertTrue(
        runtime.evaluatePendingInputAndTransition(pendingTable, MAX_PENDING_PARTITIONS));
    Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());

    @SuppressWarnings("unchecked")
    AmoroTable<Object> emptyTable = mock(AmoroTable.class);
    when(emptyTable.evaluatePendingInput(any(), anyInt())).thenReturn(Optional.empty());

    Assert.assertTrue(
        runtime.evaluatePendingInputAndTransition(emptyTable, MAX_PENDING_PARTITIONS));
    Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
  }

  @Test
  public void testPaimonAnalysisWithoutCurrentPreflightCannotPublishPending() {
    DefaultTableRuntime runtime = paimonRuntime();
    runtime.completeEmptyProcess();
    TableAnalysisKey key = analysisKey(40L, TableFormat.PAIMON);
    FormatTableAnalysis analysis = analysis(key, new AbstractOptimizingEvaluator.PendingInput());

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.currentAnalysisKey(any())).thenReturn(Optional.empty());
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(analysis.pendingInput(), true, analysis)));

    Assert.assertFalse(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));

    Assert.assertEquals(OptimizingStatus.IDLE, runtime.getOptimizingStatus());
    Assert.assertFalse(runtime.takeTableAnalysis(key).isPresent());
  }

  @Test
  public void testLegacyFormatAnalysisWithoutPreflightKeepsPendingCompatibility() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();
    TableAnalysisKey key = analysisKey(41L);
    FormatTableAnalysis analysis = analysis(key, new AbstractOptimizingEvaluator.PendingInput());

    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.currentAnalysisKey(any())).thenReturn(Optional.empty());
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(analysis.pendingInput(), true, analysis)));

    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));

    Assert.assertEquals(OptimizingStatus.PENDING, runtime.getOptimizingStatus());
    Assert.assertFalse(runtime.takeTableAnalysis(key).isPresent());
    Assert.assertEquals(
        key.encoded(),
        tableManager()
            .getTableRuntimeMata(serverTableIdentifier())
            .getTableSummary()
            .getHealthDetails()
            .getEvaluationKey());
  }

  @Test
  public void testPreflightFailureInvalidatesCurrentKey() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    TableAnalysisKey key = analysisKey(50L);

    @SuppressWarnings("unchecked")
    AmoroTable<Object> currentTable = mock(AmoroTable.class);
    when(currentTable.properties()).thenReturn(Collections.emptyMap());
    when(currentTable.currentAnalysisKey(any())).thenReturn(Optional.of(key));
    runtime.refresh(currentTable);
    Assert.assertEquals(Optional.of(key), runtime.getCurrentAnalysisKey());

    @SuppressWarnings("unchecked")
    AmoroTable<Object> failingTable = mock(AmoroTable.class);
    when(failingTable.properties()).thenReturn(Collections.emptyMap());
    when(failingTable.currentAnalysisKey(any())).thenThrow(new IllegalStateException("preflight"));

    runtime.refresh(failingTable);

    Assert.assertFalse(runtime.getCurrentAnalysisKey().isPresent());
  }

  @Test
  public void testSkippedCompletionDoesNotInvalidateCurrentAnalysis() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();
    TableAnalysisKey key = analysisKey(60L);
    FormatTableAnalysis analysis = publishAnalysis(runtime, key);
    OptimizingProcess owner = process(921L, 161L, 162L, 1021L);
    OptimizingProcess stale = process(922L, 171L, 172L, 1022L);
    Assert.assertTrue(runtime.tryAcquireProcessOwner(owner.getProcessId()));

    runtime.completeProcess(stale, true);

    Assert.assertEquals(owner.getProcessId(), runtime.getProcessId());
    Assert.assertEquals(Optional.of(key), runtime.getCurrentAnalysisKey());
    Assert.assertSame(analysis, runtime.takeTableAnalysis(key).orElse(null));
  }

  @Test
  public void testNullCompletionArgumentsDoNotInvalidateCurrentAnalysis() {
    DefaultTableRuntime runtime = getDefaultTableRuntime(serverTableIdentifier().getId());
    runtime.completeEmptyProcess();
    TableAnalysisKey key = analysisKey(61L);
    FormatTableAnalysis analysis = publishAnalysis(runtime, key);

    Assert.assertThrows(NullPointerException.class, () -> runtime.completeProcess(null, true));

    Assert.assertEquals(Optional.of(key), runtime.getCurrentAnalysisKey());
    Assert.assertSame(analysis, runtime.takeTableAnalysis(key).orElse(null));
  }

  private static OptimizingProcess process(
      long processId, long targetSnapshotId, long targetChangeSnapshotId, long planTime) {
    OptimizingProcess process = mock(OptimizingProcess.class);
    when(process.getProcessId()).thenReturn(processId);
    when(process.getTargetSnapshotId()).thenReturn(targetSnapshotId);
    when(process.getTargetChangeSnapshotId()).thenReturn(targetChangeSnapshotId);
    when(process.getOptimizingType()).thenReturn(OptimizingType.MINOR);
    when(process.getPlanTime()).thenReturn(planTime);
    when(process.getStatus()).thenReturn(ProcessStatus.SUCCESS);
    return process;
  }

  @Test
  public void testHealthDetailsSemanticallyEqualIgnoresEvaluatedAtMillis() {
    TableHealthStructure baseStructure =
        new TableHealthStructure(
            "APPEND",
            "COMPLETE",
            1_000L,
            9_000L,
            "10",
            "2",
            "1",
            Collections.singletonList(
                new TableHealthStructure.Band("SIZE_0", "0", "1024", "10", "10240", "2")),
            Collections.singletonList(
                new TableHealthStructure.Problem(
                    "p=1", 0, "SMALL_FILES", "SEVERE", "10", "10240", "2", null)));
    List<TableHealthComponent> components =
        Collections.singletonList(
            new TableHealthComponent(
                "SMALL_FILE", 80, 100, "MIN", Collections.singletonMap("files", "10")));
    Map<String, String> metrics = Collections.singletonMap("files", "10");
    List<String> reasons = Collections.singletonList("SMALL_FILES");
    TableHealthDetails baseline =
        new TableHealthDetails("v3", 10L, 11L, 1L, "fp", "key-10", components, metrics, reasons)
            .withStructure(baseStructure);

    TableHealthDetails advancedTimestamp =
        new TableHealthDetails("v3", 10L, 11L, 1L, "fp", "key-10", components, metrics, reasons)
            .withStructure(
                new TableHealthStructure(
                    "APPEND",
                    "COMPLETE",
                    99_999L,
                    9_000L,
                    "10",
                    "2",
                    "1",
                    Collections.singletonList(
                        new TableHealthStructure.Band("SIZE_0", "0", "1024", "10", "10240", "2")),
                    Collections.singletonList(
                        new TableHealthStructure.Problem(
                            "p=1", 0, "SMALL_FILES", "SEVERE", "10", "10240", "2", null))));

    Assert.assertTrue(DefaultTableRuntime.healthDetailsSemanticallyEqual(null, null));
    Assert.assertFalse(DefaultTableRuntime.healthDetailsSemanticallyEqual(baseline, null));
    Assert.assertFalse(DefaultTableRuntime.healthDetailsSemanticallyEqual(null, baseline));
    Assert.assertTrue(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(baseline, advancedTimestamp));
    Assert.assertNotEquals(baseline, advancedTimestamp);

    // Every semantic field difference in TableHealthDetails and TableHealthStructure must return
    // false.
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(baseline, baseline.withStructure(null)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            new TableHealthDetails("v4", 10L, 11L, 1L, "fp", "key-10", components, metrics, reasons)
                .withStructure(baseStructure)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            new TableHealthDetails("v3", 11L, 11L, 1L, "fp", "key-10", components, metrics, reasons)
                .withStructure(baseStructure)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            new TableHealthDetails("v3", 10L, 12L, 1L, "fp", "key-10", components, metrics, reasons)
                .withStructure(baseStructure)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            new TableHealthDetails("v3", 10L, 11L, 2L, "fp", "key-10", components, metrics, reasons)
                .withStructure(baseStructure)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            new TableHealthDetails(
                    "v3", 10L, 11L, 1L, "fp2", "key-10", components, metrics, reasons)
                .withStructure(baseStructure)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            new TableHealthDetails("v3", 10L, 11L, 1L, "fp", "key-11", components, metrics, reasons)
                .withStructure(baseStructure)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            new TableHealthDetails(
                    "v3", 10L, 11L, 1L, "fp", "key-10", Collections.emptyList(), metrics, reasons)
                .withStructure(baseStructure)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            new TableHealthDetails(
                    "v3", 10L, 11L, 1L, "fp", "key-10", components, Collections.emptyMap(), reasons)
                .withStructure(baseStructure)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            new TableHealthDetails(
                    "v3",
                    10L,
                    11L,
                    1L,
                    "fp",
                    "key-10",
                    components,
                    metrics,
                    Collections.emptyList())
                .withStructure(baseStructure)));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            baseline.withStructure(
                new TableHealthStructure(
                    "APPEND",
                    "COMPLETE",
                    1_000L,
                    9_001L,
                    "10",
                    "2",
                    "1",
                    baseStructure.getBands(),
                    baseStructure.getProblems()))));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            baseline.withStructure(
                new TableHealthStructure(
                    "PRIMARY_KEY",
                    "COMPLETE",
                    1_000L,
                    9_000L,
                    "10",
                    "2",
                    "1",
                    baseStructure.getBands(),
                    baseStructure.getProblems()))));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            baseline.withStructure(
                new TableHealthStructure(
                    "APPEND",
                    "PARTIAL",
                    1_000L,
                    9_000L,
                    "10",
                    "2",
                    "1",
                    baseStructure.getBands(),
                    baseStructure.getProblems()))));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            baseline.withStructure(
                new TableHealthStructure(
                    "APPEND",
                    "COMPLETE",
                    1_000L,
                    9_000L,
                    "11",
                    "2",
                    "1",
                    baseStructure.getBands(),
                    baseStructure.getProblems()))));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            baseline.withStructure(
                new TableHealthStructure(
                    "APPEND",
                    "COMPLETE",
                    1_000L,
                    9_000L,
                    "10",
                    "3",
                    "1",
                    baseStructure.getBands(),
                    baseStructure.getProblems()))));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            baseline.withStructure(
                new TableHealthStructure(
                    "APPEND",
                    "COMPLETE",
                    1_000L,
                    9_000L,
                    "10",
                    "2",
                    "2",
                    baseStructure.getBands(),
                    baseStructure.getProblems()))));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            baseline.withStructure(
                new TableHealthStructure(
                    "APPEND",
                    "COMPLETE",
                    1_000L,
                    9_000L,
                    "10",
                    "2",
                    "1",
                    Collections.emptyList(),
                    baseStructure.getProblems()))));
    Assert.assertFalse(
        DefaultTableRuntime.healthDetailsSemanticallyEqual(
            baseline,
            baseline.withStructure(
                new TableHealthStructure(
                    "APPEND",
                    "COMPLETE",
                    1_000L,
                    9_000L,
                    "10",
                    "2",
                    "1",
                    baseStructure.getBands(),
                    Collections.emptyList()))));
  }

  private FormatTableAnalysis publishAnalysis(DefaultTableRuntime runtime, TableAnalysisKey key) {
    FormatTableAnalysis analysis = analysis(key, new AbstractOptimizingEvaluator.PendingInput());
    @SuppressWarnings("unchecked")
    AmoroTable<Object> table = mock(AmoroTable.class);
    when(table.properties()).thenReturn(Collections.emptyMap());
    when(table.currentAnalysisKey(any())).thenReturn(Optional.of(key));
    when(table.evaluatePendingInput(any(), anyInt()))
        .thenReturn(Optional.of(new PendingInputResult(analysis.pendingInput(), true, analysis)));
    runtime.refresh(table);
    Assert.assertTrue(runtime.evaluatePendingInputAndTransition(table, MAX_PENDING_PARTITIONS));
    return analysis;
  }

  private void seedPendingSummary(DefaultTableRuntime runtime) {
    runtime
        .store()
        .begin()
        .updateTableSummary(
            summary -> {
              summary.setPendingFileSize(123L);
              summary.setPendingFileCount(4);
            })
        .commit();
  }

  private void assertPendingSummaryCleared() {
    org.apache.amoro.table.TableSummary summary =
        tableManager().getTableRuntimeMata(serverTableIdentifier()).getTableSummary();
    Assert.assertEquals(0L, summary.getPendingFileSize());
    Assert.assertEquals(0, summary.getPendingFileCount());
  }

  private Map<String, String> disabledProperties(boolean summaryEnabled) {
    Map<String, String> properties = new HashMap<>();
    properties.put("self-optimizing.enabled", "false");
    properties.put("table-summary.enabled", String.valueOf(summaryEnabled));
    return properties;
  }

  private DefaultTableRuntime paimonRuntime() {
    // Select the format at construction, as production does, rather than changing a spy's format.
    org.apache.amoro.table.TableRuntimeStore store =
        org.mockito.Mockito.spy(getDefaultTableRuntime(serverTableIdentifier().getId()).store());
    org.apache.amoro.ServerTableIdentifier id =
        org.apache.amoro.ServerTableIdentifier.of(
            serverTableIdentifier().getIdentifier(), TableFormat.PAIMON);
    id.setId(serverTableIdentifier().getId());
    org.mockito.Mockito.doReturn(id).when(store).getTableIdentifier();
    return new DefaultTableRuntime(
        store,
        () -> mock(AmoroTable.class),
        org.apache.amoro.table.StateKey.stateKey("pending_input")
            .jsonType(PaimonPendingInput.class)
            .defaultValue(new PaimonPendingInput()));
  }

  private TableAnalysisKey analysisKey(long snapshotId) {
    return analysisKey(snapshotId, TableFormat.ICEBERG);
  }

  private TableAnalysisKey analysisKey(long snapshotId, TableFormat format) {
    return new TableAnalysisKey(
        String.valueOf(serverTableIdentifier().getId()),
        format,
        snapshotId,
        TableAnalysisKey.NO_CHANGE_SNAPSHOT,
        1L,
        "fingerprint",
        "test-health-v1",
        TableAnalysisKey.NO_BASELINE,
        TableAnalysisKey.NO_BASELINE_TIME);
  }

  private FormatTableAnalysis analysis(
      TableAnalysisKey key, AbstractOptimizingEvaluator.PendingInput pendingInput) {
    TableHealthDetails details =
        new TableHealthDetails(
            key.getFormulaVersion(),
            key.getSnapshotId(),
            null,
            key.getSchemaId(),
            key.getScoringConfigFingerprint(),
            key.encoded(),
            Collections.emptyList(),
            Collections.emptyMap(),
            Collections.emptyList());
    return new FormatTableAnalysis() {
      @Override
      public TableAnalysisKey key() {
        return key;
      }

      @Override
      public AbstractOptimizingEvaluator.PendingInput pendingInput() {
        return pendingInput;
      }

      @Override
      public TableHealthDetails healthDetails() {
        return details;
      }
    };
  }
}
