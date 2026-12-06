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

package org.apache.amoro.controlplane.lance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.table.TableIdentifier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

class TestLanceFormatLifecycleContract {
  @TempDir Path directory;

  private final LanceLifecyclePluginContract plugin = new LanceLifecyclePluginContract(true);
  private final TableRuntime runtime = mock(TableRuntime.class);
  private SimulatedLanceTable table;

  @BeforeEach
  void createDataset() throws IOException {
    table =
        new SimulatedLanceTable(TableIdentifier.of("catalog", "db", "vectors"), directory, 3, 5);
    when(runtime.getFormat()).thenReturn(table.format());
    when(runtime.getTableIdentifier())
        .thenReturn(ServerTableIdentifier.of(1L, "catalog", "db", "vectors", table.format()));
  }

  @Test
  void dynamicFormatRegistersAndDeclaresManagedRecovery() {
    assertSame(table.format(), TableFormat.valueOf(FormatLifecyclePlugin.LANCE_FORMAT_NAME));
    assertEquals(Collections.singleton(table.format()), plugin.supportedFormats());
    assertTrue(plugin.supportsManagedCommitRecovery(table.format()));
    assertTrue(plugin.supportedActionClasses(TableFormat.ICEBERG).isEmpty());
  }

  @Test
  void fragmentRewriteConflictsWithIndexAcrossScopesAndRoutesByCapability() {
    ActionDescriptor rewrite = evaluate(TableActionClass.REWRITE_DATA);
    ActionDescriptor index = evaluate(TableActionClass.BUILD_INDEX);
    assertTrue(plugin.conflictPolicy(table.format()).conflictsWith(rewrite, index));
    assertTrue(plugin.conflictPolicy(table.format()).conflictsWith(index, rewrite));
    ActionDescriptor hnsw =
        ActionDescriptor.builder(TableActionClass.BUILD_INDEX, "HNSW", ActionUrgency.INDEX)
            .scopeKey("vector/hnsw")
            .requiredCapability(CapabilityTag.GPU_VECTOR)
            .build();
    assertTrue(plugin.conflictPolicy(table.format()).conflictsWith(rewrite, hnsw));

    assertCapability(rewrite, CapabilityTag.CPU_GENERAL);
    assertCapability(index, CapabilityTag.GPU_VECTOR);
  }

  @Test
  void executesFragmentPlanAndPublishesIndexAgainstCompactedManifest() throws Exception {
    List<String> original = SimulatedLanceTable.readRows(table.manifest().fragments);
    String rewriteToken = "amoro-21";
    executeAndCommit(TableActionClass.REWRITE_DATA, 21, directory.resolve("f-merged"));
    assertEquals(2L, table.manifest().version);
    assertEquals(1, table.manifest().fragments.size());
    assertEquals(original, SimulatedLanceTable.readRows(table.manifest().fragments));

    executeAndCommit(TableActionClass.BUILD_INDEX, 22, directory.resolve("ivf-pq"));
    assertEquals(3L, table.manifest().version);
    List<String> index = Files.readAllLines(table.manifest().index, StandardCharsets.UTF_8);
    assertEquals(Arrays.asList("IVF_PQ@2", "0", "1", "2", "3", "4", "5", "6", "7"), index);
    CommitReceipt receipt =
        CommitReceipt.empty(21, 1, rewriteToken, 1).markInFlight(rewriteToken, 2);
    assertEquals(
        CommitPublicationProbe.ProbeOutcome.PUBLISHED,
        plugin.publicationProbe(table.format()).probe(table, receipt));
  }

  private void executeAndCommit(TableActionClass action, long processId, Path output)
      throws Exception {
    ActionDescriptor descriptor = evaluate(action);
    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, descriptor)
                .table(table)
                .processId(processId)
                .expectedPinnedVersion(table.version())
                .build());
    assertTrue(plan.isReady());
    LanceLifecyclePluginContract.FragmentTask task =
        (LanceLifecyclePluginContract.FragmentTask) plan.getTasks().get(0);
    assertEquals(table.manifest().version, task.getInput().version());
    task.setOutputBytes(task.getInput().execute(output));
    plugin
        .createCommitter(
            ActionCommitContext.builder(table, descriptor)
                .processId(processId)
                .shardEpoch(1)
                .targetVersionId(table.manifest().version)
                .commitToken(CommitReceipt.defaultCommitToken(processId))
                .successTasks(plan.getTasks())
                .build())
        .get()
        .commit();
  }

  @Test
  void manifestFloorProtectsFragmentsDuringEitherOptimizingAction() throws IOException {
    SimulatedLanceTable.Manifest original = table.manifest();
    Path compacted =
        Files.write(
            directory.resolve("f-compacted"), SimulatedLanceTable.readRows(original.fragments));
    table.publish(1L, Collections.singletonList(compacted), null, null);
    for (TableActionClass active :
        Arrays.asList(TableActionClass.REWRITE_DATA, TableActionClass.BUILD_INDEX)) {
      List<VersionPin> pins =
          Collections.singletonList(VersionPin.of(7, active, 1, original.commitTime(), 2));
      for (TableActionClass maintenance :
          Arrays.asList(TableActionClass.EXPIRE_VERSIONS, TableActionClass.RECLAIM_STORAGE)) {
        ActionEvalContext context =
            ActionEvalContext.builder(runtime, maintenance).table(table).activePins(pins).build();
        assertTrue(plugin.evaluate(context).isRetryable());
        ActionDescriptor descriptor = evaluate(maintenance);
        assertTrue(
            plugin
                .plan(
                    ActionPlanContext.builder(runtime, descriptor)
                        .table(table)
                        .activePins(pins)
                        .build())
                .isEmpty());
        table.expireBefore(context.minRetentionOrderMillis(TableVersionStamp.DEFAULT_DOMAIN));
        table.reclaimUnreferencedFragments();
        assertTrue(Files.exists(original.file));
        assertTrue(original.fragments.stream().allMatch(Files::exists));
      }
    }
    table.expireBefore(Long.MAX_VALUE);
    table.reclaimUnreferencedFragments();
    assertFalse(Files.exists(original.file));
    assertTrue(original.fragments.stream().noneMatch(Files::exists));
    assertTrue(Files.exists(compacted));
  }

  @Test
  void transactionPublicationIsRecoverableAndFailsClosedOnIoUncertainty() throws IOException {
    CommitPublicationProbe probe = plugin.publicationProbe(table.format());
    String token = "amoro-11";
    CommitReceipt inFlight = CommitReceipt.empty(11, 1, token, 1).markInFlight(token, 2);
    assertEquals(CommitPublicationProbe.ProbeOutcome.INDETERMINATE, probe.probe(table, inFlight));
    table.publish(
        1L, table.manifest().fragments, null, LanceLifecyclePluginContract.transactionId(token));
    Path published = table.manifest().file;
    table.publish(
        2L, table.manifest().fragments, null, LanceLifecyclePluginContract.transactionId("other"));
    assertEquals(CommitPublicationProbe.ProbeOutcome.PUBLISHED, probe.probe(table, inFlight));
    Files.delete(published);
    assertEquals(CommitPublicationProbe.ProbeOutcome.INDETERMINATE, probe.probe(table, inFlight));
  }

  private ActionDescriptor evaluate(TableActionClass action) {
    return plugin
        .evaluate(ActionEvalContext.builder(runtime, action).table(table).build())
        .getDescriptor();
  }

  private void assertCapability(ActionDescriptor action, CapabilityTag expected) {
    TableActionPlan plan =
        plugin.plan(
            ActionPlanContext.builder(runtime, action)
                .table(table)
                .processId(1)
                .expectedPinnedVersion(table.version())
                .build());
    assertTrue(plan.isReady());
    assertEquals(expected, action.getRequiredCapability());
    assertEquals(expected, plan.effectiveCapability(plan.getTasks().get(0)));
  }
}
