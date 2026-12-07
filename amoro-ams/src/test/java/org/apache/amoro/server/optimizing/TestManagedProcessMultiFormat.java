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

package org.apache.amoro.server.optimizing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.optimizing.MetricsSummary;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.server.controlplane.envelope.TableControlEnvelope;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcess;
import org.apache.amoro.server.controlplane.optimizing.ManagedOptimizingProcessView;
import org.apache.amoro.server.controlplane.optimizing.ManagedTask;
import org.apache.amoro.server.controlplane.optimizing.PlanningMemoryBudget;
import org.apache.amoro.server.controlplane.optimizing.QuotaLedger;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/** Verifies format-neutral task metrics and the process view consumed by the dashboard. */
class TestManagedProcessMultiFormat {

  @Test
  @DisplayName("Iceberg RewriteStageTask.toMetricsSummary() returns the backing MetricsSummary")
  void icebergTaskExposesMetricsSummaryUnchanged() {
    RewriteStageTask task = icebergTask();
    TaskMetricsSummary exposed = task.toMetricsSummary();

    // Zero-behaviour-change contract: it's the same field, not a copy.
    assertSame(task.getSummary(), exposed, "Iceberg descriptor must hand out its summary as-is");
    assertInstanceOf(MetricsSummary.class, exposed);

    Map<String, String> map = exposed.summaryAsMap(false);
    // The empty RewriteFilesInput contributes zero files; the canonical Iceberg key is present.
    assertEquals("0", map.get(MetricsSummary.INPUT_DATA_FILES));
    assertEquals("0", map.get(MetricsSummary.OUTPUT_DATA_FILES));
  }

  @Test
  @DisplayName(
      "Iceberg-only aggregation still produces a MetricsSummary (no regression on the happy path)")
  void icebergOnlyAggregationReturnsMetricsSummary() {
    RewriteStageTask task = icebergTask();
    MetricsSummary aggregated =
        MetricsSummary.aggregate(Collections.singletonList(task.toMetricsSummary()));

    assertNotNull(aggregated);
    // The aggregate round-trips the zero counts — nothing exploded on the familiar Iceberg shape.
    assertEquals(0, aggregated.getRewriteDataFileCnt());
    assertEquals(0, aggregated.getNewDataFileCnt());
  }

  // ---------- Scenario 2: Paimon acceptance ------------------------------------------------------

  @Test
  @DisplayName(
      "Paimon PaimonCompactionTask.toMetricsSummary() emits Iceberg-compatible keys without CCE")
  void paimonTaskEmitsIcebergCompatibleKeys() {
    PaimonCompactionTask task = paimonTaskWithOutput(/* compactedFiles= */ 5, /* produced= */ 1);

    // No ClassCastException: the descriptor returns a TaskMetricsSummary directly, not a cast of a
    // Paimon-specific summary into something the queue does not understand.
    TaskMetricsSummary adapted = task.toMetricsSummary();
    assertNotNull(adapted);

    Map<String, String> map = adapted.summaryAsMap(false);
    assertTrue(
        map.containsKey("input-data-files"),
        "Paimon summary must expose input-data-files for dashboard compatibility");
    assertTrue(map.containsKey("input-data-size"));
    assertTrue(map.containsKey("output-data-files"));
    assertTrue(map.containsKey("output-data-size"));

    // Numbers should reflect the AppendCompactTask output — compacted -> input, produced -> output.
    assertEquals("5", map.get("input-data-files"));
    assertEquals("1", map.get("output-data-files"));
  }

  @Test
  @DisplayName("Paimon-only aggregation reads counts via the Paimon adapter, not cast")
  void paimonOnlyAggregation() {
    PaimonCompactionTask a = paimonTaskWithOutput(3, 1);
    PaimonCompactionTask b = paimonTaskWithOutput(4, 2);

    MetricsSummary aggregated =
        MetricsSummary.aggregate(Arrays.asList(a.toMetricsSummary(), b.toMetricsSummary()));

    assertNotNull(aggregated);
    // Paimon compacted counts funnel into the "input-data-files" slot of MetricsSummary (rewrite*
    // fields) via fromMap; the aggregate sums both tasks.
    assertEquals(3 + 4, aggregated.getRewriteDataFileCnt());
    assertEquals(1 + 2, aggregated.getNewDataFileCnt());
  }

  // ---------- Scenario 3: Mixed Iceberg + Paimon in the same aggregation -------------------------

  @Test
  @DisplayName("Mixed Iceberg + Paimon aggregation completes without ClassCastException")
  void mixedAggregationIsSafe() {
    RewriteStageTask iceberg = icebergTask();
    PaimonCompactionTask paimon = paimonTaskWithOutput(7, 2);

    MetricsSummary aggregated =
        MetricsSummary.aggregate(
            Arrays.asList(iceberg.toMetricsSummary(), paimon.toMetricsSummary()));

    assertNotNull(aggregated);
    // Paimon contributes 7 compacted files as "input-data-files" (rewriteDataFileCnt slot on
    // MetricsSummary), Iceberg contributes 0 from its empty input.
    assertEquals(7, aggregated.getRewriteDataFileCnt());
    assertEquals(2, aggregated.getNewDataFileCnt());
  }

  @Test
  void managedProcessViewAggregatesBothDescriptorTypes() {
    ManagedTask iceberg =
        new ManagedTask(new TaskRuntime<>(new OptimizingTaskId(10L, 1), icebergTask()), 0, 0, 0);
    ManagedTask paimon =
        new ManagedTask(
            new TaskRuntime<>(new OptimizingTaskId(10L, 2), paimonTaskWithOutput(7, 2)), 0, 0, 0);
    TableControlEnvelope envelope = new TableControlEnvelope(1L, (byte) 0);
    ManagedOptimizingProcess process =
        new ManagedOptimizingProcess(
            envelope,
            10L,
            TableActionClass.REWRITE_DATA,
            OptimizingType.MINOR,
            CapabilityTag.CPU_GENERAL,
            false,
            false,
            new QuotaLedger(),
            new PlanningMemoryBudget(1024),
            Arrays.asList(iceberg, paimon),
            null);
    ManagedOptimizingProcessView view =
        new ManagedOptimizingProcessView(process, 1L, -1L, 0L, () -> {});
    Map<String, String> summary = view.getSummary().summaryAsMap(false);
    assertEquals("7", summary.get(MetricsSummary.INPUT_DATA_FILES));
    assertEquals("2", summary.get(MetricsSummary.OUTPUT_DATA_FILES));
    assertEquals(2, process.taskRuntimes().size());
  }

  private static RewriteStageTask icebergTask() {
    RewriteFilesInput emptyInput =
        new RewriteFilesInput(
            new DataFile[0],
            new DataFile[0],
            new ContentFile<?>[0],
            new ContentFile<?>[0],
            /* table= */ null);
    return new RewriteStageTask(1L, "p=1", emptyInput, new HashMap<>());
  }

  private static PaimonCompactionTask paimonTaskWithOutput(long compactedFiles, long produced) {
    PaimonCompactionInput input =
        new PaimonCompactionInput(null, new byte[] {1}, 2, "commit-user", "p=1", 0L);
    PaimonCompactionTask task = new PaimonCompactionTask(1L, "p=1", input, new HashMap<>());

    PaimonCompactionOutput output =
        new PaimonCompactionOutput(
            /* snapshotBytes= */ new byte[] {9},
            /* serializerVersion= */ 3,
            /* compactedFileCount= */ compactedFiles,
            /* compactedFileSize= */ compactedFiles * 100L,
            /* producedFileCount= */ produced,
            /* producedFileSize= */ produced * 90L);
    ByteBuffer buffer = SerializationUtil.simpleSerialize(output);
    byte[] outBytes = new byte[buffer.remaining()];
    buffer.get(outBytes);
    task.setOutputBytes(outBytes);
    return task;
  }
}
