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

package org.apache.amoro.controlplane;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.controlplane.spi.ActionCommitContext;
import org.apache.amoro.controlplane.spi.ActionDescriptor;
import org.apache.amoro.controlplane.spi.ActionEvalContext;
import org.apache.amoro.controlplane.spi.ActionPlanContext;
import org.apache.amoro.controlplane.spi.ActionUrgency;
import org.apache.amoro.controlplane.spi.CapabilityTag;
import org.apache.amoro.controlplane.spi.CleanupTimestampField;
import org.apache.amoro.controlplane.spi.ExecutionMode;
import org.apache.amoro.controlplane.spi.ExecutionRequirement;
import org.apache.amoro.controlplane.spi.ExternalAsyncJobSpec;
import org.apache.amoro.controlplane.spi.FormatLifecyclePlugin;
import org.apache.amoro.controlplane.spi.LocalActionTask;
import org.apache.amoro.controlplane.spi.LocalMaintenanceSpec;
import org.apache.amoro.controlplane.spi.PinExclusionCapability;
import org.apache.amoro.controlplane.spi.StandardMaintenanceOp;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TableActionEvaluation;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.controlplane.spi.VersionPin;
import org.apache.amoro.maintainer.ExternalTableMetadataSnapshot;
import org.apache.amoro.maintainer.ExternalTableMetadataSyncer;
import org.apache.amoro.maintainer.MaintainerMetrics;
import org.apache.amoro.maintainer.OptimizingInfo;
import org.apache.amoro.maintainer.TableMaintainerContext;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.optimizing.FormatTableAnalysis;
import org.apache.amoro.optimizing.PendingInputResult;
import org.apache.amoro.optimizing.TableOptimizingCommitter;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.process.EngineType;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.ExternalProcessIds;
import org.apache.amoro.process.HttpRemoteSparkStandAloneSubmit;
import org.apache.amoro.process.LocalExecutionEngine;
import org.apache.amoro.process.LocalProcess;
import org.apache.amoro.process.ProcessStatus;
import org.apache.amoro.process.RemoteSubmitRejectedBeforeDispatchException;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.process.SubmitProbeResult;
import org.apache.amoro.process.SubmitRecoveryCapability;
import org.apache.amoro.process.TableProcess;
import org.apache.amoro.process.TableProcessStore;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.amoro.shade.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.amoro.table.FormatPendingInput;
import org.apache.amoro.table.StateKey;
import org.apache.amoro.table.health.TableAnalysisKey;
import org.apache.amoro.table.health.TableHealthDetails;
import org.apache.amoro.utils.JacksonUtil;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Contract tests for S010 PR1 unified lifecycle scheduling SPI models, execution requirements,
 * context propagation, remote/local execution bounds, and fenced metadata syncers.
 */
public class TestUnifiedLifecycleSpiContracts {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  @Test
  public void testExecutionRequirementFactoriesDefaultsValidationAndEquality() {
    ExecutionRequirement optimizerReq =
        ExecutionRequirement.optimizerTasks(CapabilityTag.GPU_VECTOR);
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, optimizerReq.getMode());
    assertEquals(CapabilityTag.GPU_VECTOR, optimizerReq.getRequiredCapability());
    assertNull(optimizerReq.getEngineName());
    assertEquals(0, optimizerReq.getConcurrencyLimit());
    assertEquals(PinExclusionCapability.NONE, optimizerReq.getPinCapability());

    ExecutionRequirement localDefaultPin = ExecutionRequirement.localMaintenance(0);
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, localDefaultPin.getMode());
    assertNull(localDefaultPin.getRequiredCapability());
    assertNull(localDefaultPin.getEngineName());
    assertEquals(0, localDefaultPin.getConcurrencyLimit());
    assertEquals(PinExclusionCapability.NONE, localDefaultPin.getPinCapability());

    ExecutionRequirement localFinePin =
        ExecutionRequirement.localMaintenance(
            3, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER);
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, localFinePin.getMode());
    assertEquals(3, localFinePin.getConcurrencyLimit());
    assertEquals(
        PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER, localFinePin.getPinCapability());

    ExecutionRequirement externalDefaultPin =
        ExecutionRequirement.externalAsyncEngine("  sl-spark-http  ");
    assertEquals(ExecutionMode.EXTERNAL_ASYNC_ENGINE, externalDefaultPin.getMode());
    assertNull(externalDefaultPin.getRequiredCapability());
    assertEquals("sl-spark-http", externalDefaultPin.getEngineName());
    assertEquals(0, externalDefaultPin.getConcurrencyLimit());
    assertEquals(PinExclusionCapability.NONE, externalDefaultPin.getPinCapability());

    ExecutionRequirement externalExplicitNone =
        ExecutionRequirement.externalAsyncEngine("sl-spark-http", PinExclusionCapability.NONE);
    assertEquals(PinExclusionCapability.NONE, externalExplicitNone.getPinCapability());
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ExecutionRequirement.externalAsyncEngine(
                "sl-spark-http", PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER));

    // Invalid argument rejections
    assertThrows(NullPointerException.class, () -> ExecutionRequirement.optimizerTasks(null));
    assertThrows(IllegalArgumentException.class, () -> ExecutionRequirement.localMaintenance(-1));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ExecutionRequirement.localMaintenance(
                -1, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER));
    assertThrows(NullPointerException.class, () -> ExecutionRequirement.localMaintenance(1, null));
    assertThrows(
        IllegalArgumentException.class, () -> ExecutionRequirement.externalAsyncEngine(null));
    assertThrows(
        IllegalArgumentException.class, () -> ExecutionRequirement.externalAsyncEngine("   "));
    assertThrows(
        IllegalArgumentException.class,
        () -> ExecutionRequirement.externalAsyncEngine("", PinExclusionCapability.NONE));
    assertThrows(
        NullPointerException.class,
        () -> ExecutionRequirement.externalAsyncEngine("sl-spark-http", null));

    // Equality & hashCode
    assertEquals(externalDefaultPin, externalExplicitNone);
    assertEquals(externalDefaultPin.hashCode(), externalExplicitNone.hashCode());
    assertNotEquals(localDefaultPin, localFinePin);
    assertNotEquals(localDefaultPin, ExecutionRequirement.localMaintenance(1));
    assertNotEquals(optimizerReq, ExecutionRequirement.optimizerTasks(CapabilityTag.CPU_GENERAL));
    assertNotEquals(optimizerReq, localDefaultPin);
    assertNotEquals(externalDefaultPin, localDefaultPin);
  }

  @Test
  public void testTableActionEvaluationRequirementsLegacyCompatAndConfirmDemand() {
    TableVersionStamp observed = TableVersionStamp.singleDomain(100L, 5000L);
    TableVersionStamp pin = TableVersionStamp.singleDomain(100L, 5000L);

    ActionDescriptor rewriteDesc =
        ActionDescriptor.builder(
                TableActionClass.REWRITE_DATA, "rewrite-data", ActionUrgency.REWRITE)
            .requiredCapability(CapabilityTag.GPU_VECTOR)
            .build();
    ActionDescriptor expireDesc =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();

    // Legacy overloads populate OPTIMIZER_TASKS for optimizing lanes and null for maintenance
    TableActionEvaluation legacyOptimizing =
        TableActionEvaluation.necessary(rewriteDesc, observed, pin);
    assertEquals(
        ExecutionRequirement.optimizerTasks(CapabilityTag.GPU_VECTOR),
        legacyOptimizing.getExecutionRequirement());
    TableActionEvaluation legacyOptimizingWithUntypedNull =
        TableActionEvaluation.necessary(rewriteDesc, observed, pin, null);
    assertNull(legacyOptimizingWithUntypedNull.getReusableAnalysis());
    assertEquals(
        ExecutionRequirement.optimizerTasks(CapabilityTag.GPU_VECTOR),
        legacyOptimizingWithUntypedNull.getExecutionRequirement());
    TableActionEvaluation legacyOptimizingWithAnalysis =
        TableActionEvaluation.necessary(rewriteDesc, observed, pin, stubAnalysis(3, 1024L));
    assertEquals(
        ExecutionRequirement.optimizerTasks(CapabilityTag.GPU_VECTOR),
        legacyOptimizingWithAnalysis.getExecutionRequirement());

    TableActionEvaluation legacyMaintenance =
        TableActionEvaluation.necessary(expireDesc, observed, TableVersionStamp.empty());
    assertNull(legacyMaintenance.getExecutionRequirement());

    // Explicit requirement overloads
    ExecutionRequirement localExpireReq =
        ExecutionRequirement.localMaintenance(
            2, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER);
    TableActionEvaluation explicitMaintenance =
        TableActionEvaluation.necessaryWithRequirement(
            expireDesc, observed, TableVersionStamp.empty(), localExpireReq);
    assertEquals(localExpireReq, explicitMaintenance.getExecutionRequirement());

    ExecutionRequirement explicitOptReq =
        ExecutionRequirement.optimizerTasks(CapabilityTag.GPU_VECTOR);
    FormatTableAnalysis initialAnalysis = stubAnalysis(4, 2048L);
    TableActionEvaluation explicitWithAnalysis =
        TableActionEvaluation.necessary(
            rewriteDesc, observed, pin, initialAnalysis, explicitOptReq);
    assertEquals(explicitOptReq, explicitWithAnalysis.getExecutionRequirement());
    assertSame(initialAnalysis, explicitWithAnalysis.getReusableAnalysis());

    // Capability consistency enforced for OPTIMIZER_TASKS evaluations
    ExecutionRequirement mismatchedCapReq =
        ExecutionRequirement.optimizerTasks(CapabilityTag.HIGH_MEM);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableActionEvaluation.necessaryWithRequirement(
                rewriteDesc, observed, pin, mismatchedCapReq));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableActionEvaluation.necessary(
                rewriteDesc, observed, pin, initialAnalysis, mismatchedCapReq));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            TableActionEvaluation.necessaryWithRequirement(
                expireDesc, observed, TableVersionStamp.empty(), explicitOptReq));

    // Null requirement rejected on explicit overloads
    assertThrows(
        NullPointerException.class,
        () ->
            TableActionEvaluation.necessaryWithRequirement(
                expireDesc, observed, TableVersionStamp.empty(), null));
    assertThrows(
        NullPointerException.class,
        () -> TableActionEvaluation.necessary(rewriteDesc, observed, pin, initialAnalysis, null));

    // notNecessary & retryAfter never carry an ExecutionRequirement
    assertNull(TableActionEvaluation.notNecessary(observed).getExecutionRequirement());
    assertNull(TableActionEvaluation.notNecessary(observed, 100L).getExecutionRequirement());
    assertNull(
        TableActionEvaluation.notNecessary(observed, 100L, initialAnalysis)
            .getExecutionRequirement());
    assertNull(TableActionEvaluation.retryAfter(observed, 250L).getExecutionRequirement());
    assertNull(
        TableActionEvaluation.retryAfter(observed, 250L, initialAnalysis)
            .getExecutionRequirement());

    // confirmDemand with input == null preserves ExecutionRequirement and falls back to analysis
    FormatTableAnalysis confirmedAnalysis = stubAnalysis(9, 9000L);
    PendingInputResult nullInputResult =
        new PendingInputResult(null, null, true, confirmedAnalysis);
    assertNull(nullInputResult.optimizingPendingInput());

    TableActionEvaluation confirmedWithNullInput =
        explicitWithAnalysis.confirmDemand(nullInputResult, 1000L);
    assertTrue(confirmedWithNullInput.isNecessary());
    assertEquals(explicitOptReq, confirmedWithNullInput.getExecutionRequirement());
    assertSame(confirmedAnalysis, confirmedWithNullInput.getReusableAnalysis());
    assertEquals(9, confirmedWithNullInput.getPendingFileCount());
    assertEquals(9000L, confirmedWithNullInput.getPendingFileSize());

    // confirmDemand with input == null and analysis == null still preserves ExecutionRequirement
    PendingInputResult nullInputNoAnalysis = new PendingInputResult(null, null, true, null);
    TableActionEvaluation confirmedNoAnalysis =
        explicitWithAnalysis.confirmDemand(nullInputNoAnalysis, 1000L);
    assertEquals(explicitOptReq, confirmedNoAnalysis.getExecutionRequirement());
    assertEquals(-1, confirmedNoAnalysis.getPendingFileCount());
    assertEquals(0L, confirmedNoAnalysis.getPendingFileSize());

    // confirmDemand with input != null preserves ExecutionRequirement and uses
    // optimizingPendingInput
    FormatPendingInput optimizingInput = stubPendingInput(5, 4096L);
    PendingInputResult nonNullInputResult =
        new PendingInputResult(FormatPendingInput.EMPTY, optimizingInput, true, confirmedAnalysis);
    TableActionEvaluation confirmedWithInput =
        explicitWithAnalysis.confirmDemand(nonNullInputResult, 1000L);
    assertTrue(confirmedWithInput.isNecessary());
    assertEquals(explicitOptReq, confirmedWithInput.getExecutionRequirement());
    assertSame(confirmedAnalysis, confirmedWithInput.getReusableAnalysis());
    assertEquals(5, confirmedWithInput.getPendingFileCount());
    assertEquals(4096L, confirmedWithInput.getPendingFileSize());

    // confirmDemand when optimizingNecessary == false drops ExecutionRequirement
    PendingInputResult unnecessaryResult =
        new PendingInputResult(FormatPendingInput.EMPTY, false, confirmedAnalysis);
    TableActionEvaluation confirmedNotNecessary =
        explicitWithAnalysis.confirmDemand(unnecessaryResult, 1000L);
    assertFalse(confirmedNotNecessary.isNecessary());
    assertFalse(confirmedNotNecessary.isRetryable());
    assertNull(confirmedNotNecessary.getExecutionRequirement());

    PendingInputResult retryResult = PendingInputResult.retryPlanning(confirmedAnalysis, 6000L);
    TableActionEvaluation confirmedRetry = explicitWithAnalysis.confirmDemand(retryResult, 1000L);
    assertFalse(confirmedRetry.isNecessary());
    assertTrue(confirmedRetry.isRetryable());
    assertEquals(5000L, confirmedRetry.getNextCheckDelayMillis());
    assertNull(confirmedRetry.getExecutionRequirement());
  }

  @Test
  public void testActionEvalContextAndPlanContextContracts() {
    TableRuntime runtime = dummyRuntime();

    // Default actionKey uses actionClass:defaultActionName
    ActionEvalContext defaultCtx =
        ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS).build();
    assertEquals("EXPIRE_VERSIONS:expire-versions", defaultCtx.getActionKey());

    ActionEvalContext namedCtx =
        ActionEvalContext.builder(runtime, TableActionClass.EXPIRE_VERSIONS)
            .actionName("  expire-snapshots  ")
            .build();
    assertEquals("expire-snapshots", namedCtx.getActionName());
    assertEquals("EXPIRE_VERSIONS:expire-snapshots", namedCtx.getActionKey());

    ActionEvalContext legacyNamedCtx =
        ActionEvalContext.builder(runtime, TableActionClass.RECLAIM_STORAGE)
            .legacyAction(IcebergActions.CLEAN_ORPHAN)
            .build();
    assertEquals(
        "RECLAIM_STORAGE:" + IcebergActions.CLEAN_ORPHAN.getName(), legacyNamedCtx.getActionKey());

    // Explicit actionKey override is preserved on non-name toBuilder edits
    ActionEvalContext explicitKeyCtx =
        ActionEvalContext.builder(runtime, TableActionClass.RECLAIM_STORAGE)
            .actionName("clean-orphan-files")
            .actionKey("custom:reclaim-key")
            .build();
    assertEquals("custom:reclaim-key", explicitKeyCtx.getActionKey());
    assertEquals(
        "custom:reclaim-key",
        explicitKeyCtx.toBuilder().forceEvaluate(true).build().getActionKey());

    // withActionName and toBuilder().actionName(...) NEVER retain a stale explicit actionKey
    ActionEvalContext switchedViaWith =
        explicitKeyCtx.withActionName("clean-dangling-delete-files");
    assertEquals("clean-dangling-delete-files", switchedViaWith.getActionName());
    assertEquals("RECLAIM_STORAGE:clean-dangling-delete-files", switchedViaWith.getActionKey());

    ActionEvalContext switchedViaToBuilder =
        explicitKeyCtx.toBuilder().actionName("expire-orphan").build();
    assertEquals("expire-orphan", switchedViaToBuilder.getActionName());
    assertEquals("RECLAIM_STORAGE:expire-orphan", switchedViaToBuilder.getActionKey());

    ActionEvalContext clearedName = switchedViaWith.withActionName(null);
    assertNull(clearedName.getActionName());
    assertEquals("RECLAIM_STORAGE:reclaim-storage", clearedName.getActionKey());

    // Reusing the same Builder after setting actionKey resets actionKey when actionName changes
    ActionEvalContext.Builder reusedBuilder =
        ActionEvalContext.builder(runtime, TableActionClass.RECLAIM_STORAGE);
    ActionEvalContext firstBuilt =
        reusedBuilder.actionName("a").actionKey("RECLAIM_STORAGE:a").build();
    assertEquals("a", firstBuilt.getActionName());
    assertEquals("RECLAIM_STORAGE:a", firstBuilt.getActionKey());
    ActionEvalContext secondBuilt = reusedBuilder.actionName("b").build();
    assertEquals("b", secondBuilt.getActionName());
    assertEquals("RECLAIM_STORAGE:b", secondBuilt.getActionKey());

    // ActionPlanContext admittedRequirement + toBuilder preservation
    ActionDescriptor descriptor =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ActionPlanContext defaultPlanCtx = ActionPlanContext.builder(runtime, descriptor).build();
    assertNull(defaultPlanCtx.getAdmittedRequirement());

    ExecutionRequirement admittedReq =
        ExecutionRequirement.localMaintenance(
            4, PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER);
    ActionPlanContext admittedPlanCtx =
        ActionPlanContext.builder(runtime, descriptor)
            .processId(42L)
            .admittedRequirement(admittedReq)
            .build();
    assertEquals(admittedReq, admittedPlanCtx.getAdmittedRequirement());

    ActionPlanContext rebuiltPlanCtx = admittedPlanCtx.toBuilder().planTimeMillis(999L).build();
    assertEquals(admittedReq, rebuiltPlanCtx.getAdmittedRequirement());
    assertEquals(999L, rebuiltPlanCtx.getPlanTimeMillis());
    assertEquals(42L, rebuiltPlanCtx.getProcessId());

    ActionPlanContext clearedPlanCtx = rebuiltPlanCtx.toBuilder().admittedRequirement(null).build();
    assertNull(clearedPlanCtx.getAdmittedRequirement());
  }

  @Test
  public void testLocalMaintenanceSpecXorTimestampValidationAndImmutability() throws Exception {
    LocalActionTask customTask = ctx -> Collections.singletonMap("synced", "true");

    LocalMaintenanceSpec standardDefault =
        LocalMaintenanceSpec.standard(StandardMaintenanceOp.EXPIRE_SNAPSHOTS);
    assertTrue(standardDefault.isStandardOp());
    assertEquals(StandardMaintenanceOp.EXPIRE_SNAPSHOTS, standardDefault.getStandardOp());
    assertNull(standardDefault.getCustomTask());
    assertEquals(CleanupTimestampField.NONE, standardDefault.getTimestampField());
    assertNull(standardDefault.getTimestampOverrideMillis());
    assertTrue(standardDefault.getProcessParameters().isEmpty());

    LocalMaintenanceSpec standardNullField =
        LocalMaintenanceSpec.standard(StandardMaintenanceOp.CLEAN_ORPHAN_FILES, null);
    assertEquals(CleanupTimestampField.NONE, standardNullField.getTimestampField());

    LocalMaintenanceSpec customDefault = LocalMaintenanceSpec.custom(customTask);
    assertFalse(customDefault.isStandardOp());
    assertNull(customDefault.getStandardOp());
    assertSame(customTask, customDefault.getCustomTask());
    assertEquals(CleanupTimestampField.NONE, customDefault.getTimestampField());
    assertNull(customDefault.getTimestampOverrideMillis());

    // ProcessParameters defensive copy & immutability
    Map<String, String> sourceParams = new LinkedHashMap<>();
    sourceParams.put("retention", "7d");
    LocalMaintenanceSpec fullStandard =
        LocalMaintenanceSpec.standard(
            StandardMaintenanceOp.EXPIRE_DATA,
            CleanupTimestampField.LAST_DATA_EXPIRING_TIME,
            0L,
            sourceParams);
    sourceParams.put("mutated", "should-not-leak");
    assertEquals(Collections.singletonMap("retention", "7d"), fullStandard.getProcessParameters());
    assertThrows(
        UnsupportedOperationException.class,
        () -> fullStandard.getProcessParameters().put("k", "v"));
    LocalMaintenanceSpec equalFullStandard =
        LocalMaintenanceSpec.standard(
            StandardMaintenanceOp.EXPIRE_DATA,
            CleanupTimestampField.LAST_DATA_EXPIRING_TIME,
            0L,
            Collections.singletonMap("retention", "7d"));
    assertEquals(fullStandard, equalFullStandard);
    assertEquals(fullStandard.hashCode(), equalFullStandard.hashCode());
    assertNotEquals(fullStandard, standardDefault);

    // Reject null keys or values in processParameters
    Map<String, String> nullValParams = Collections.singletonMap("k", null);
    assertThrows(
        NullPointerException.class,
        () ->
            LocalMaintenanceSpec.standard(
                StandardMaintenanceOp.EXPIRE_DATA,
                CleanupTimestampField.LAST_DATA_EXPIRING_TIME,
                10L,
                nullValParams));

    // Null XOR argument & negative timestampOverrideMillis rejections
    assertThrows(NullPointerException.class, () -> LocalMaintenanceSpec.standard(null));
    assertThrows(NullPointerException.class, () -> LocalMaintenanceSpec.custom(null));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            LocalMaintenanceSpec.standard(
                StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
                CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
                -1L,
                null));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            LocalMaintenanceSpec.custom(
                customTask, CleanupTimestampField.LAST_DATA_EXPIRING_TIME, -5L, null));

    // Constructor-level strict XOR guard (neither or both supplied)
    Constructor<LocalMaintenanceSpec> ctor =
        LocalMaintenanceSpec.class.getDeclaredConstructor(
            StandardMaintenanceOp.class,
            LocalActionTask.class,
            CleanupTimestampField.class,
            Long.class,
            Map.class);
    ctor.setAccessible(true);
    InvocationTargetException bothNull =
        assertThrows(
            InvocationTargetException.class,
            () -> ctor.newInstance(null, null, CleanupTimestampField.NONE, null, null));
    assertTrue(bothNull.getCause() instanceof IllegalArgumentException);

    InvocationTargetException bothPresent =
        assertThrows(
            InvocationTargetException.class,
            () ->
                ctor.newInstance(
                    StandardMaintenanceOp.AUTO_CREATE_TAGS,
                    customTask,
                    CleanupTimestampField.NONE,
                    null,
                    null));
    assertTrue(bothPresent.getCause() instanceof IllegalArgumentException);
  }

  @Test
  public void testExternalAsyncJobSpecLegacyAndCurrentJsonContracts() throws Exception {
    // 009 JSON missing cleanupTimestampField and cleanupTimestampOverrideMillis defaults safely
    String legacy009Json =
        "{\"actionName\":\"expire-snapshots\",\"executionEngine\":\"sl-spark-http\","
            + "\"parameters\":{\"hql\":\"CALL sys.expire_snapshots('cat.db.tbl', 7)\"},"
            + "\"maxRetries\":2}";
    ExternalAsyncJobSpec legacyRestored =
        OBJECT_MAPPER.readValue(legacy009Json, ExternalAsyncJobSpec.class);
    assertEquals("expire-snapshots", legacyRestored.getActionName());
    assertEquals("sl-spark-http", legacyRestored.getExecutionEngine());
    assertEquals(2, legacyRestored.getMaxRetries());
    assertEquals(CleanupTimestampField.NONE, legacyRestored.getCleanupTimestampField());
    assertNull(legacyRestored.getCleanupTimestampOverrideMillis());
    assertNull(legacyRestored.getPreparedProcess());

    // Explicit null optional fields also default cleanly
    String explicitNullsJson =
        "{\"actionName\":\"clean-orphan\",\"executionEngine\":\"local\","
            + "\"parameters\":{},\"maxRetries\":0,"
            + "\"cleanupTimestampField\":null,\"cleanupTimestampOverrideMillis\":null}";
    ExternalAsyncJobSpec nullFieldsRestored =
        JacksonUtil.parseObject(explicitNullsJson, ExternalAsyncJobSpec.class);
    assertEquals(CleanupTimestampField.NONE, nullFieldsRestored.getCleanupTimestampField());
    assertNull(nullFieldsRestored.getCleanupTimestampOverrideMillis());

    // 010 JSON round-trip with cleanupTimestampField & cleanupTimestampOverrideMillis
    TableProcess dummyProcess =
        stubTableProcess(
            dummyRuntime(),
            new LocalExecutionEngine(),
            IcebergActions.EXPIRE_SNAPSHOTS,
            Collections.singletonMap("retention", "7d"));
    ExternalAsyncJobSpec spec010 =
        ExternalAsyncJobSpec.fromProcess(
            dummyProcess, 3, CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME, 1700000001234L);
    assertSame(dummyProcess, spec010.getPreparedProcess());

    String mapperJson = OBJECT_MAPPER.writeValueAsString(spec010);
    JsonNode tree = OBJECT_MAPPER.readTree(mapperJson);
    assertEquals("LAST_SNAPSHOTS_EXPIRING_TIME", tree.get("cleanupTimestampField").asText());
    assertEquals(1700000001234L, tree.get("cleanupTimestampOverrideMillis").asLong());
    assertFalse(tree.has("preparedProcess"));

    ExternalAsyncJobSpec fromMapper =
        OBJECT_MAPPER.readValue(mapperJson, ExternalAsyncJobSpec.class);
    assertEquals(spec010, fromMapper);
    assertEquals(spec010.hashCode(), fromMapper.hashCode());
    assertNull(fromMapper.getPreparedProcess());

    String jacksonUtilJson = JacksonUtil.toJSONString(spec010);
    JsonNode jacksonUtilTree = OBJECT_MAPPER.readTree(jacksonUtilJson);
    assertTrue(jacksonUtilTree.get("cleanupTimestampField").isTextual());
    assertEquals(
        "LAST_SNAPSHOTS_EXPIRING_TIME", jacksonUtilTree.get("cleanupTimestampField").asText());
    ExternalAsyncJobSpec fromJacksonUtil =
        JacksonUtil.parseObject(jacksonUtilJson, ExternalAsyncJobSpec.class);
    assertEquals(spec010, fromJacksonUtil);
    assertEquals(
        CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
        fromJacksonUtil.getCleanupTimestampField());
    assertEquals(1700000001234L, fromJacksonUtil.getCleanupTimestampOverrideMillis());

    // StateKey round-trip
    StateKey<ExternalAsyncJobSpec> externalSpecKey =
        StateKey.stateKey("external_job_spec")
            .jsonType(ExternalAsyncJobSpec.class)
            .defaultValue(ExternalAsyncJobSpec.of("expire", "local", null, 0));
    assertEquals(spec010, externalSpecKey.deserialize(externalSpecKey.serialize(spec010)));

    // JacksonUtil (which sets WRITE_ENUMS_USING_INDEX=true) emits exact enum names for SPI enums
    assertEquals(
        "\"LAST_SNAPSHOTS_EXPIRING_TIME\"",
        JacksonUtil.toJSONString(CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME));
    assertEquals(
        "\"FINE_GRAINED_LOCAL_MAINTAINER\"",
        JacksonUtil.toJSONString(PinExclusionCapability.FINE_GRAINED_LOCAL_MAINTAINER));
    for (ExecutionMode mode : ExecutionMode.values()) {
      assertEquals("\"" + mode.name() + "\"", JacksonUtil.toJSONString(mode));
    }
    assertEquals(ExecutionMode.OPTIMIZER_TASKS, JacksonUtil.parseObject("0", ExecutionMode.class));
    assertEquals(
        ExecutionMode.EXTERNAL_ASYNC_ENGINE, JacksonUtil.parseObject("1", ExecutionMode.class));
    assertEquals(
        ExecutionMode.LOCAL_AMS_MAINTENANCE, JacksonUtil.parseObject("2", ExecutionMode.class));
    assertEquals(
        "\"EXPIRE_SNAPSHOTS\"", JacksonUtil.toJSONString(StandardMaintenanceOp.EXPIRE_SNAPSHOTS));
    for (SubmitRecoveryCapability capability : SubmitRecoveryCapability.values()) {
      assertEquals("\"" + capability.name() + "\"", JacksonUtil.toJSONString(capability));
      assertEquals(
          capability,
          JacksonUtil.parseObject("\"" + capability.name() + "\"", SubmitRecoveryCapability.class));
    }
    for (SubmitProbeResult.Outcome outcome : SubmitProbeResult.Outcome.values()) {
      assertEquals("\"" + outcome.name() + "\"", JacksonUtil.toJSONString(outcome));
      assertEquals(
          outcome,
          JacksonUtil.parseObject("\"" + outcome.name() + "\"", SubmitProbeResult.Outcome.class));
    }

    // withCleanupTimestamp updates watermark fields while retaining preparedProcess
    ExternalAsyncJobSpec updated =
        spec010.withCleanupTimestamp(CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME, 0L);
    assertEquals(
        CleanupTimestampField.LAST_ORPHAN_FILES_CLEAN_TIME, updated.getCleanupTimestampField());
    assertEquals(0L, updated.getCleanupTimestampOverrideMillis());
    assertSame(dummyProcess, updated.getPreparedProcess());

    // Strict rejection of negative overrides and corrupt 010 payloads
    assertThrows(
        IllegalArgumentException.class,
        () ->
            ExternalAsyncJobSpec.of(
                "expire",
                "local",
                null,
                1,
                CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME,
                -1L));
    String[] invalidPayloads = {
      "{\"actionName\":\"expire\",\"executionEngine\":\"local\",\"maxRetries\":1,"
          + "\"cleanupTimestampField\":1}",
      "{\"actionName\":\"expire\",\"executionEngine\":\"local\",\"maxRetries\":1,"
          + "\"cleanupTimestampField\":\"UNKNOWN_FIELD\"}",
      "{\"actionName\":\"expire\",\"executionEngine\":\"local\",\"maxRetries\":1,"
          + "\"cleanupTimestampOverrideMillis\":-5}",
      "{\"actionName\":\"expire\",\"executionEngine\":\"local\",\"maxRetries\":1,"
          + "\"cleanupTimestampOverrideMillis\":\"123\"}",
      "{\"actionName\":\"expire\",\"executionEngine\":\"local\",\"maxRetries\":1,"
          + "\"cleanupTimestampOverrideMillis\":12.5}"
    };
    for (String badJson : invalidPayloads) {
      assertThrows(
          Exception.class,
          () -> OBJECT_MAPPER.readValue(badJson, ExternalAsyncJobSpec.class),
          "Expected rejection for JSON: " + badJson);
    }
  }

  @Test
  public void testTableActionPlanThreeModeFactoriesAndStructuralInvariants() throws Exception {
    ActionDescriptor expireDesc =
        ActionDescriptor.builder(
                TableActionClass.EXPIRE_VERSIONS,
                "expire-snapshots",
                ActionUrgency.NORMAL_MAINTENANCE)
            .build();
    ActionDescriptor rewriteDesc =
        ActionDescriptor.builder(TableActionClass.REWRITE_DATA, "rewrite", ActionUrgency.REWRITE)
            .build();
    TableVersionStamp stamp = TableVersionStamp.singleDomain(77L, 1000L);
    LocalMaintenanceSpec localSpec =
        LocalMaintenanceSpec.standard(
            StandardMaintenanceOp.EXPIRE_SNAPSHOTS,
            CleanupTimestampField.LAST_SNAPSHOTS_EXPIRING_TIME);
    ExternalAsyncJobSpec externalSpec =
        ExternalAsyncJobSpec.of("expire-snapshots", "sl-spark-http", null, 2);
    StagedTaskDescriptor<String, String, String> task = new DummyStagedTask(1L);

    // LOCAL_AMS_MAINTENANCE factory
    TableActionPlan localPlan = TableActionPlan.localMaintenance(expireDesc, stamp, 11L, localSpec);
    assertEquals(TableActionPlan.PlanStatus.READY, localPlan.getStatus());
    assertTrue(localPlan.isReady());
    assertFalse(localPlan.isEmpty());
    assertFalse(localPlan.isReplanRequired());
    assertEquals(ExecutionMode.LOCAL_AMS_MAINTENANCE, localPlan.getMode());
    assertSame(localSpec, localPlan.getLocalMaintenanceSpec());
    assertNull(localPlan.getExternalJobSpec());
    assertTrue(localPlan.getTasks().isEmpty());
    assertFalse(localPlan.isRequiresCentralCommit());
    assertEquals(0, localPlan.getMaxTaskRetries());
    assertEquals(11L, localPlan.getPlannedProcessId());

    // empty(...) and replanRequired(...) across all 3 ExecutionModes
    for (ExecutionMode mode : ExecutionMode.values()) {
      TableActionPlan emptyPlan = TableActionPlan.empty(expireDesc, mode, stamp, 12L);
      assertEquals(TableActionPlan.PlanStatus.EMPTY, emptyPlan.getStatus());
      assertTrue(emptyPlan.isEmpty());
      assertFalse(emptyPlan.isReady());
      assertFalse(emptyPlan.isReplanRequired());
      assertEquals(mode, emptyPlan.getMode());
      assertTrue(emptyPlan.getTasks().isEmpty());
      assertNull(emptyPlan.getLocalMaintenanceSpec());
      assertNull(emptyPlan.getExternalJobSpec());
      assertFalse(emptyPlan.isRequiresCentralCommit());

      TableActionPlan replanPlan = TableActionPlan.replanRequired(expireDesc, mode, stamp, 13L);
      assertEquals(TableActionPlan.PlanStatus.REPLAN_REQUIRED, replanPlan.getStatus());
      assertTrue(replanPlan.isReplanRequired());
      assertFalse(replanPlan.isReady());
      assertFalse(replanPlan.isEmpty());
      assertEquals(mode, replanPlan.getMode());
      assertTrue(replanPlan.getTasks().isEmpty());
      assertNull(replanPlan.getLocalMaintenanceSpec());
      assertNull(replanPlan.getExternalJobSpec());
      assertFalse(replanPlan.isRequiresCentralCommit());
    }

    // Public factory null & negative argument guards
    assertThrows(
        NullPointerException.class,
        () -> TableActionPlan.localMaintenance(expireDesc, stamp, 1L, null));
    assertThrows(
        NullPointerException.class,
        () -> TableActionPlan.externalAsyncEngine(expireDesc, stamp, 1L, null));
    assertThrows(
        NullPointerException.class,
        () -> TableActionPlan.optimizerTasks(rewriteDesc, stamp, 1L, true, null, null, null, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> TableActionPlan.localMaintenance(expireDesc, stamp, -1L, localSpec));

    // Constructor-level 3-mode structural invariants reject every illegal combination
    Constructor<TableActionPlan> ctor =
        TableActionPlan.class.getDeclaredConstructor(
            TableActionPlan.PlanStatus.class,
            ExecutionMode.class,
            ActionDescriptor.class,
            TableVersionStamp.class,
            long.class,
            boolean.class,
            List.class,
            ExternalAsyncJobSpec.class,
            LocalMaintenanceSpec.class,
            Map.class,
            Map.class,
            int.class,
            org.apache.amoro.optimizing.OptimizingType.class);
    ctor.setAccessible(true);

    // Non-READY (EMPTY / REPLAN_REQUIRED) rejects tasks, externalSpec, localSpec, or centralCommit
    for (TableActionPlan.PlanStatus nonReady :
        Arrays.asList(
            TableActionPlan.PlanStatus.EMPTY, TableActionPlan.PlanStatus.REPLAN_REQUIRED)) {
      assertPlanInvariantRejected(
          ctor,
          nonReady,
          ExecutionMode.OPTIMIZER_TASKS,
          rewriteDesc,
          stamp,
          false,
          Collections.singletonList(task),
          null,
          null);
      assertPlanInvariantRejected(
          ctor,
          nonReady,
          ExecutionMode.EXTERNAL_ASYNC_ENGINE,
          expireDesc,
          stamp,
          false,
          Collections.emptyList(),
          externalSpec,
          null);
      assertPlanInvariantRejected(
          ctor,
          nonReady,
          ExecutionMode.LOCAL_AMS_MAINTENANCE,
          expireDesc,
          stamp,
          false,
          Collections.emptyList(),
          null,
          localSpec);
      assertPlanInvariantRejected(
          ctor,
          nonReady,
          ExecutionMode.OPTIMIZER_TASKS,
          rewriteDesc,
          stamp,
          true,
          Collections.emptyList(),
          null,
          null);
    }

    // READY + LOCAL_AMS_MAINTENANCE rejects null spec, non-empty tasks, externalSpec, centralCommit
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.LOCAL_AMS_MAINTENANCE,
        expireDesc,
        stamp,
        false,
        Collections.emptyList(),
        null,
        null);
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.LOCAL_AMS_MAINTENANCE,
        expireDesc,
        stamp,
        false,
        Collections.singletonList(task),
        null,
        localSpec);
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.LOCAL_AMS_MAINTENANCE,
        expireDesc,
        stamp,
        false,
        Collections.emptyList(),
        externalSpec,
        localSpec);
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.LOCAL_AMS_MAINTENANCE,
        expireDesc,
        stamp,
        true,
        Collections.emptyList(),
        null,
        localSpec);

    // READY + EXTERNAL_ASYNC_ENGINE rejects null spec, tasks, localSpec, centralCommit
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.EXTERNAL_ASYNC_ENGINE,
        expireDesc,
        stamp,
        false,
        Collections.emptyList(),
        null,
        null);
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.EXTERNAL_ASYNC_ENGINE,
        expireDesc,
        stamp,
        false,
        Collections.singletonList(task),
        externalSpec,
        null);
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.EXTERNAL_ASYNC_ENGINE,
        expireDesc,
        stamp,
        false,
        Collections.emptyList(),
        externalSpec,
        localSpec);
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.EXTERNAL_ASYNC_ENGINE,
        expireDesc,
        stamp,
        true,
        Collections.emptyList(),
        externalSpec,
        null);

    // READY + OPTIMIZER_TASKS rejects empty tasks, externalSpec, localSpec
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.OPTIMIZER_TASKS,
        rewriteDesc,
        stamp,
        true,
        Collections.emptyList(),
        null,
        null);
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.OPTIMIZER_TASKS,
        rewriteDesc,
        stamp,
        true,
        Collections.singletonList(task),
        externalSpec,
        null);
    assertPlanInvariantRejected(
        ctor,
        TableActionPlan.PlanStatus.READY,
        ExecutionMode.OPTIMIZER_TASKS,
        rewriteDesc,
        stamp,
        true,
        Collections.singletonList(task),
        null,
        localSpec);
  }

  @Test
  public void testTableMaintainerContextActiveVersionPinsFilteringAndDefaults() {
    TableMaintainerContext emptyCtx = new StubMaintainerContext(Collections.emptySet(), null);
    assertTrue(emptyCtx.getActiveVersionPins().isEmpty());
    assertTrue(emptyCtx.getActiveVersionPins(TableVersionStamp.DEFAULT_DOMAIN).isEmpty());
    assertTrue(emptyCtx.getActiveVersionPins(null).isEmpty());
    assertTrue(emptyCtx.getActiveVersionPins("   ").isEmpty());

    VersionPin baseLowerBoundZero =
        VersionPin.of(
            10L, TableActionClass.REWRITE_DATA, TableVersionStamp.BASE_DOMAIN, 50L, 0L, 1L);
    VersionPin baseLater =
        VersionPin.of(
            11L, TableActionClass.BUILD_INDEX, TableVersionStamp.BASE_DOMAIN, 90L, 2000L, 2L);
    VersionPin changePin =
        VersionPin.of(
            12L, TableActionClass.REWRITE_DATA, TableVersionStamp.CHANGE_DOMAIN, 33L, 0L, 3L);
    Set<Long> legacyPinnedIds = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(50L, 90L)));

    List<VersionPin> rawPins = Arrays.asList(baseLowerBoundZero, null, baseLater, changePin);
    TableMaintainerContext ctx = new StubMaintainerContext(legacyPinnedIds, rawPins);

    assertEquals(rawPins, ctx.getActiveVersionPins());
    assertEquals(legacyPinnedIds, ctx.getPinnedVersionIds());
    assertEquals(legacyPinnedIds, ctx.getPinnedVersionIds(TableVersionStamp.BASE_DOMAIN));

    // Domain trimming & filtering
    List<VersionPin> basePins = ctx.getActiveVersionPins("  base \t");
    assertEquals(Arrays.asList(baseLowerBoundZero, baseLater), basePins);
    assertEquals(0L, basePins.get(0).getRetentionOrderMillis());
    assertThrows(UnsupportedOperationException.class, () -> basePins.add(changePin));

    List<VersionPin> changePins = ctx.getActiveVersionPins(TableVersionStamp.CHANGE_DOMAIN);
    assertEquals(Collections.singletonList(changePin), changePins);
    assertEquals(0L, changePins.get(0).getRetentionOrderMillis());

    // Null, blank, or unmatched domains return empty list safely
    assertTrue(ctx.getActiveVersionPins(null).isEmpty());
    assertTrue(ctx.getActiveVersionPins("").isEmpty());
    assertTrue(ctx.getActiveVersionPins("   ").isEmpty());
    assertTrue(ctx.getActiveVersionPins("default").isEmpty());

    // Legacy getPinnedVersionIds remains intact
    assertEquals(legacyPinnedIds, ctx.getPinnedVersionIds());
  }

  @Test
  public void testFormatLifecyclePluginDefaultContracts() {
    Map<TableFormat, Set<TableActionClass>> formats = new HashMap<>();
    formats.put(
        TableFormat.ICEBERG,
        EnumSet.of(TableActionClass.REWRITE_DATA, TableActionClass.EXPIRE_VERSIONS));
    formats.put(TableFormat.PAIMON, EnumSet.of(TableActionClass.BUILD_INDEX));
    formats.put(
        TableFormat.MIXED_HIVE,
        EnumSet.of(
            TableActionClass.EXPIRE_VERSIONS,
            TableActionClass.RECLAIM_STORAGE,
            TableActionClass.SYNC_METADATA));

    FormatLifecyclePlugin plugin = new MinimalFormatLifecyclePlugin(formats);

    // validateProperties default is a side-effect-free no-op
    plugin.validateProperties(null);
    plugin.validateProperties(Collections.emptyMap());
    plugin.validateProperties(Collections.singletonMap("arbitrary.key", "invalid-or-unused"));

    // isOptimizingEnabled checks optimizing lanes only and rejects null format
    assertTrue(plugin.isOptimizingEnabled(TableFormat.ICEBERG));
    assertTrue(plugin.isOptimizingEnabled(TableFormat.PAIMON));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.MIXED_HIVE));
    assertFalse(plugin.isOptimizingEnabled(TableFormat.MIXED_ICEBERG));
    assertFalse(plugin.isOptimizingEnabled(null));

    FormatLifecyclePlugin nullActionSetPlugin =
        new MinimalFormatLifecyclePlugin(Collections.emptyMap()) {
          @Override
          public Set<TableActionClass> supportedActionClasses(TableFormat format) {
            return null;
          }
        };
    assertFalse(nullActionSetPlugin.isOptimizingEnabled(TableFormat.ICEBERG));

    // requiredStates, initialDelay, scheduleInterval defaults
    assertTrue(plugin.requiredStates(TableFormat.ICEBERG).isEmpty());
    Optional<Duration> defaultInitialDelay =
        plugin.initialDelay(TableFormat.ICEBERG, "expire-snapshots");
    assertFalse(defaultInitialDelay.isPresent());
    assertNotEquals(Optional.of(Duration.ZERO), defaultInitialDelay);

    assertFalse(
        plugin
            .scheduleInterval(TableFormat.ICEBERG, dummyRuntime(), "expire-snapshots")
            .isPresent());
  }

  @Test
  public void testExecuteEngineSubmitProbeResultAndExternalProcessIdsContracts() {
    // ExternalProcessIds.normalize and isPresent
    assertNull(ExternalProcessIds.normalize(null));
    assertNull(ExternalProcessIds.normalize(""));
    assertNull(ExternalProcessIds.normalize("   \t\n "));
    assertEquals("qid-1", ExternalProcessIds.normalize(" qid-1 "));

    assertFalse(ExternalProcessIds.isPresent(null));
    assertFalse(ExternalProcessIds.isPresent(""));
    assertFalse(ExternalProcessIds.isPresent("   "));
    assertTrue(ExternalProcessIds.isPresent(" qid-1 "));

    // SubmitProbeResult factories & validation
    SubmitProbeResult found = SubmitProbeResult.found(" qid-1 ");
    assertTrue(found.isFound());
    assertFalse(found.isDefinitelyNotSubmitted());
    assertFalse(found.isUnknown());
    assertEquals(SubmitProbeResult.Outcome.FOUND, found.getOutcome());
    assertEquals("qid-1", found.getExternalProcessId());
    assertEquals(SubmitProbeResult.found("qid-1"), found);
    assertEquals(SubmitProbeResult.found("qid-1").hashCode(), found.hashCode());

    assertThrows(IllegalArgumentException.class, () -> SubmitProbeResult.found(null));
    assertThrows(IllegalArgumentException.class, () -> SubmitProbeResult.found(""));
    assertThrows(IllegalArgumentException.class, () -> SubmitProbeResult.found("   "));

    SubmitProbeResult notSubmitted = SubmitProbeResult.definitelyNotSubmitted();
    assertTrue(notSubmitted.isDefinitelyNotSubmitted());
    assertFalse(notSubmitted.isFound());
    assertFalse(notSubmitted.isUnknown());
    assertEquals(SubmitProbeResult.Outcome.DEFINITELY_NOT_SUBMITTED, notSubmitted.getOutcome());
    assertNull(notSubmitted.getExternalProcessId());

    SubmitProbeResult unknown = SubmitProbeResult.unknown();
    assertTrue(unknown.isUnknown());
    assertFalse(unknown.isFound());
    assertFalse(unknown.isDefinitelyNotSubmitted());
    assertEquals(SubmitProbeResult.Outcome.UNKNOWN, unknown.getOutcome());
    assertNull(unknown.getExternalProcessId());
    assertNotEquals(found, notSubmitted);
    assertNotEquals(notSubmitted, unknown);

    // ExecuteEngine defaults
    AtomicReference<TableProcess> submittedRef = new AtomicReference<>();
    ExecuteEngine defaultEngine =
        new ExecuteEngine() {
          @Override
          public EngineType engineType() {
            return EngineType.of("stub");
          }

          @Override
          public ProcessStatus getStatus(String processIdentifier) {
            return ProcessStatus.RUNNING;
          }

          @Override
          public String submitTableProcess(TableProcess tableProcess) {
            submittedRef.set(tableProcess);
            return "ext-123";
          }

          @Override
          public ProcessStatus tryCancelTableProcess(
              TableProcess tableProcess, String processIdentifier) {
            return ProcessStatus.CANCELED;
          }

          @Override
          public void open(Map<String, String> properties) {}

          @Override
          public void close() {}

          @Override
          public String name() {
            return "stub";
          }
        };

    assertEquals(SubmitRecoveryCapability.NONE, defaultEngine.submitRecoveryCapability());
    assertEquals(SubmitProbeResult.unknown(), defaultEngine.probeSubmitIntent("intent-1"));

    TableProcess process =
        stubTableProcess(
            dummyRuntime(), defaultEngine, IcebergActions.EXPIRE_SNAPSHOTS, Collections.emptyMap());
    assertEquals("ext-123", defaultEngine.submitTableProcess(process, "intent-1"));
    assertSame(process, submittedRef.get());
    submittedRef.set(null);
    assertEquals("ext-123", defaultEngine.submitTableProcess(process, null));
    assertSame(process, submittedRef.get());
  }

  @Test
  public void testHttpRemoteSparkSubmitRequestConstructionAndPreDispatchValidation()
      throws Exception {
    AtomicInteger networkAttempts = new AtomicInteger(0);
    AtomicReference<Consumer<HttpExchange>> serverHandler =
        new AtomicReference<>(
            exchange -> {
              try {
                exchange.sendResponseHeaders(500, -1);
              } catch (Exception ignored) {
                // ignore
              } finally {
                exchange.close();
              }
            });
    HttpServer server =
        HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        exchange -> {
          networkAttempts.incrementAndGet();
          serverHandler.get().accept(exchange);
        });
    server.start();
    try {
      String validBaseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
      HttpRemoteSparkStandAloneSubmit engine = new HttpRemoteSparkStandAloneSubmit();
      Map<String, String> props = new HashMap<>();
      props.put("base-url", validBaseUrl + "/");
      props.put("default-spark-version", "354");
      props.put("source-tag", "amoro-maintenance");
      props.put("execute.user", "spark_admin");
      engine.open(props);

      assertEquals(SubmitRecoveryCapability.NONE, engine.submitRecoveryCapability());

      // SQL literal & identifier escaping per Spark 3.5.4 rules
      assertEquals("a\\'b\\\\c\\\\", HttpRemoteSparkStandAloneSubmit.escapeSqlLiteral("a'b\\c\\"));
      assertEquals("my``table", HttpRemoteSparkStandAloneSubmit.escapeSqlIdentifier("my`table"));
      assertThrows(
          IllegalArgumentException.class,
          () -> HttpRemoteSparkStandAloneSubmit.escapeSqlLiteral(null));
      assertThrows(
          IllegalArgumentException.class,
          () -> HttpRemoteSparkStandAloneSubmit.escapeSqlLiteral("abc\0def"));
      assertThrows(
          IllegalArgumentException.class,
          () -> HttpRemoteSparkStandAloneSubmit.escapeSqlLiteral("${env:SECRET}"));
      assertThrows(
          IllegalArgumentException.class,
          () -> HttpRemoteSparkStandAloneSubmit.escapeSqlIdentifier("   "));
      assertThrows(
          IllegalArgumentException.class,
          () -> HttpRemoteSparkStandAloneSubmit.escapeSqlIdentifier("tbl\0name"));
      assertThrows(
          IllegalArgumentException.class,
          () -> HttpRemoteSparkStandAloneSubmit.escapeSqlIdentifier("${var}"));

      // Valid CALL sys.expire_snapshots(...) with escaped literal/identifier & optional SET prefix
      String escapedTable = HttpRemoteSparkStandAloneSubmit.escapeSqlLiteral("cat.db.tbl'a\\b");
      String escapedCatalog = HttpRemoteSparkStandAloneSubmit.escapeSqlIdentifier("my`cat");
      String expireSql =
          "SET spark.sql.legacy.timeParserPolicy=LEGACY; "
              + "CALL `"
              + escapedCatalog
              + "`.sys.expire_snapshots(table => '"
              + escapedTable
              + "', retain_last => 5)";
      Map<String, String> expireParams = new HashMap<>();
      expireParams.put("hql", expireSql);
      expireParams.put("userId", "42");
      expireParams.put("conf", "spark.executor.memory=2g");
      TableProcess expireProcess =
          stubTableProcess(dummyRuntime(), engine, IcebergActions.EXPIRE_SNAPSHOTS, expireParams);

      JsonNode expireJson = OBJECT_MAPPER.readTree(engine.buildSubmitRequestJson(expireProcess));
      assertEquals("sql", expireJson.get("jobType").asText());
      assertEquals("spark_admin", expireJson.get("curUser").asText());
      assertEquals("amoro-maintenance", expireJson.get("sourceTag").asText());
      assertEquals(354, expireJson.get("sparkVersion").asInt());
      assertEquals(42, expireJson.get("userId").asInt());
      assertEquals("spark.executor.memory=2g", expireJson.get("conf").asText());
      String renderedHql = expireJson.get("hql").asText();
      assertTrue(renderedHql.contains("SET spark.custom.spark354.enable=true;"));
      assertTrue(renderedHql.endsWith("\n" + expireSql));

      // Valid CALL sys.remove_orphan_files(...), positional CALL, zero-arg CALL, SELECT, SHOW, SET
      String orphanSql =
          "CALL sys.remove_orphan_files(table => 'cat.db.tbl', "
              + "older_than => '2026-01-01 00:00:00', dry_run => false, parallelism => 4);";
      TableProcess orphanProcess =
          stubTableProcess(
              dummyRuntime(),
              engine,
              IcebergActions.CLEAN_ORPHAN,
              Collections.singletonMap("hql", orphanSql));
      JsonNode orphanJson = OBJECT_MAPPER.readTree(engine.buildSubmitRequestJson(orphanProcess));
      assertTrue(orphanJson.get("hql").asText().endsWith("\n" + orphanSql));

      String[] validSqlForms = {
        "SET spark.sql.shuffle.partitions=4; " + orphanSql,
        "CALL sys.compact('db.tbl')",
        "CALL sys.noop()",
        "SELECT 1",
        "SHOW TABLES",
        "SET -v; SELECT 1;"
      };
      for (String validSql : validSqlForms) {
        HttpRemoteSparkStandAloneSubmit.validateSparkSql(validSql);
      }

      // Pre-dispatch rejections must throw RemoteSubmitRejectedBeforeDispatchException with ZERO
      // network attempt
      List<Map<String, String>> invalidParamCases = new ArrayList<>();
      invalidParamCases.add(Collections.emptyMap());
      invalidParamCases.add(Collections.singletonMap("hql", "   "));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots('cat.db.tbl\0')"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots('${env:SECRET}')"));
      invalidParamCases.add(Collections.singletonMap("hql", "DROP TABLE prod.secret"));
      invalidParamCases.add(
          Collections.singletonMap(
              "hql", "CALL sys.expire_snapshots('cat.db.tbl'); DROP TABLE prod.secret"));
      invalidParamCases.add(
          Collections.singletonMap(
              "hql", "CALL sys.expire_snapshots('cat.db.tbl\\\\'); DROP TABLE prod.secret"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "SELECT 1; CALL sys.expire_snapshots('cat.db.tbl')"));
      invalidParamCases.add(Collections.singletonMap("hql", "SET a=1; DROP TABLE prod.secret"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots('t') -- trailing comment"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots('t') /* block comment */"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots('unterminated"));
      invalidParamCases.add(Collections.singletonMap("hql", "CALL sys.expire_snapshots('t'))"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots(r'foo\\'); DROP TABLE t"));
      // Malformed CALL & SET structure (B-03)
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots(table => )"));
      invalidParamCases.add(Collections.singletonMap("hql", "CALL sys.expire_snapshots(=> 'a')"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots(table => 'a', )"));
      invalidParamCases.add(Collections.singletonMap("hql", "CALL sys.expire_snapshots(, 'a')"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots('a', , 'b')"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots(a.b => 'a')"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots(a => b => c)"));
      invalidParamCases.add(Collections.singletonMap("hql", "CALL sys.expire_snapshots"));
      invalidParamCases.add(Collections.singletonMap("hql", "CALL ()"));
      invalidParamCases.add(Collections.singletonMap("hql", "CALL sys.()"));
      invalidParamCases.add(
          Collections.singletonMap("hql", "CALL sys.expire_snapshots(table => 'a') EXTRA"));
      invalidParamCases.add(Collections.singletonMap("hql", "SET =1; SELECT 1"));

      Map<String, String> nonIntUserId = new HashMap<>();
      nonIntUserId.put("hql", orphanSql);
      nonIntUserId.put("userId", "not-an-int");
      invalidParamCases.add(nonIntUserId);

      Map<String, String> blankUserId = new HashMap<>();
      blankUserId.put("hql", orphanSql);
      blankUserId.put("userId", "   ");
      invalidParamCases.add(blankUserId);

      Map<String, String> nullUserId = new HashMap<>();
      nullUserId.put("hql", orphanSql);
      nullUserId.put("userId", null);
      invalidParamCases.add(nullUserId);

      Map<String, String> badSparkVer = new HashMap<>();
      badSparkVer.put("hql", orphanSql);
      badSparkVer.put("sparkVersion", "0");
      invalidParamCases.add(badSparkVer);

      for (Map<String, String> badParams : invalidParamCases) {
        TableProcess badProcess =
            stubTableProcess(dummyRuntime(), engine, IcebergActions.EXPIRE_SNAPSHOTS, badParams);
        assertThrows(
            RemoteSubmitRejectedBeforeDispatchException.class,
            () -> engine.submitTableProcess(badProcess),
            "Expected pre-dispatch rejection for params: " + badParams);
      }
      assertThrows(
          RemoteSubmitRejectedBeforeDispatchException.class, () -> engine.submitTableProcess(null));
      assertEquals(0, networkAttempts.get(), "Pre-dispatch validation must never touch network");

      // Invalid baseUrl cases fail before any network dispatch
      String[] invalidBaseUrls = {
        null,
        "",
        "   ",
        "ftp://127.0.0.1:" + server.getAddress().getPort(),
        "http:///missing-host",
        "http://user:pass@127.0.0.1:" + server.getAddress().getPort(),
        "http://127.0.0.1:" + server.getAddress().getPort() + "?query=1",
        "http://127.0.0.1:" + server.getAddress().getPort() + "#fragment",
        "http://127.0.0.1:0",
        "http://127.0.0.1:70000",
        "not a valid uri"
      };
      for (String badUrl : invalidBaseUrls) {
        HttpRemoteSparkStandAloneSubmit badEndpointEngine = new HttpRemoteSparkStandAloneSubmit();
        Map<String, String> badEndpointProps = new HashMap<>();
        badEndpointProps.put("base-url", badUrl);
        badEndpointEngine.open(badEndpointProps);
        TableProcess validProcess =
            stubTableProcess(
                dummyRuntime(),
                badEndpointEngine,
                IcebergActions.EXPIRE_SNAPSHOTS,
                Collections.singletonMap("hql", orphanSql));
        assertThrows(
            RemoteSubmitRejectedBeforeDispatchException.class,
            () -> badEndpointEngine.submitTableProcess(validProcess),
            "Expected pre-dispatch rejection for base-url: " + badUrl);
      }
      assertEquals(0, networkAttempts.get(), "Invalid baseUrl must never touch network");

      // Post-dispatch HTTP failures must NOT throw RemoteSubmitRejectedBeforeDispatchException
      networkAttempts.set(0);
      serverHandler.set(
          exchange -> sendHttpResponse(exchange, 500, "{\"code\":1,\"msg\":\"server error\"}"));
      RuntimeException http500Ex =
          assertThrows(RuntimeException.class, () -> engine.submitTableProcess(orphanProcess));
      assertFalse(http500Ex instanceof RemoteSubmitRejectedBeforeDispatchException);
      assertEquals(1, networkAttempts.get());

      serverHandler.set(exchange -> sendHttpResponse(exchange, 200, "{malformed-json"));
      RuntimeException malformedJsonEx =
          assertThrows(RuntimeException.class, () -> engine.submitTableProcess(orphanProcess));
      assertFalse(malformedJsonEx instanceof RemoteSubmitRejectedBeforeDispatchException);
      assertEquals(2, networkAttempts.get());

      serverHandler.set(
          exchange -> sendHttpResponse(exchange, 200, "{\"code\":0,\"data\":{\"qid\":\"   \"}}"));
      RuntimeException blankQidEx =
          assertThrows(RuntimeException.class, () -> engine.submitTableProcess(orphanProcess));
      assertFalse(blankQidEx instanceof RemoteSubmitRejectedBeforeDispatchException);
      assertEquals(3, networkAttempts.get());

      serverHandler.set(
          exchange ->
              sendHttpResponse(exchange, 200, "{\"code\":0,\"data\":{\"qid\":\"  9988  \"}}"));
      assertEquals("9988", engine.submitTableProcess(orphanProcess));
      assertEquals(4, networkAttempts.get());
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testLocalExecutionEngineQueueBoundsSaturationAndStrayEntryAbsence() throws Exception {
    // Queue capacity <= 0 rejected for both default pool and per-pool override
    LocalExecutionEngine badDefaultEngine = new LocalExecutionEngine();
    Map<String, String> badDefaultProps = new HashMap<>();
    badDefaultProps.put("pool.default.thread-count", "1");
    badDefaultProps.put("pool.default.queue-capacity", "0");
    assertThrows(IllegalArgumentException.class, () -> badDefaultEngine.open(badDefaultProps));

    LocalExecutionEngine badCustomEngine = new LocalExecutionEngine();
    Map<String, String> badCustomProps = new HashMap<>();
    badCustomProps.put("pool.expire-snapshots.thread-count", "1");
    badCustomProps.put("pool.expire-snapshots.queue-capacity", "-2");
    assertThrows(IllegalArgumentException.class, () -> badCustomEngine.open(badCustomProps));

    // 1. Default queue capacity (256) saturation rejects with AbortPolicy and leaves NO stray entry
    LocalExecutionEngine defaultCapEngine = new LocalExecutionEngine();
    CountDownLatch defaultStarted = new CountDownLatch(1);
    CountDownLatch defaultRelease = new CountDownLatch(1);
    try {
      defaultCapEngine.open(Collections.singletonMap("pool.default.thread-count", "1"));
      Map<String, ?> processesMap = extractProcessesMap(defaultCapEngine);

      // 1 active worker task + 256 queued tasks = 257 admitted
      defaultCapEngine.submitTableProcess(
          localProcess(
              dummyRuntime(),
              defaultCapEngine,
              "default",
              () -> {
                defaultStarted.countDown();
                awaitQuietly(defaultRelease);
              }));
      assertTrue(defaultStarted.await(5, TimeUnit.SECONDS), "Worker task should start");

      for (int i = 0; i < 256; i++) {
        defaultCapEngine.submitTableProcess(
            localProcess(dummyRuntime(), defaultCapEngine, "default", () -> {}));
      }
      assertEquals(257, processesMap.size());

      AtomicBoolean rejectedRan = new AtomicBoolean(false);
      assertThrows(
          RemoteSubmitRejectedBeforeDispatchException.class,
          () ->
              defaultCapEngine.submitTableProcess(
                  localProcess(
                      dummyRuntime(), defaultCapEngine, "default", () -> rejectedRan.set(true))));
      assertFalse(rejectedRan.get(), "AbortPolicy must never run rejected task on caller thread");
      assertEquals(257, processesMap.size(), "Rejected submission must leave no stray entry");
    } finally {
      defaultRelease.countDown();
      defaultCapEngine.close();
    }

    // 2. Per-pool queue capacity override (1) saturation + non-LocalProcess / closed rejection
    LocalExecutionEngine overrideEngine = new LocalExecutionEngine();
    CountDownLatch customStarted = new CountDownLatch(1);
    CountDownLatch customRelease = new CountDownLatch(1);
    try {
      Map<String, String> overrideProps = new HashMap<>();
      overrideProps.put("pool.default.thread-count", "1");
      overrideProps.put("pool.default.queue-capacity", "8");
      overrideProps.put("pool.expire-snapshots.thread-count", "1");
      overrideProps.put("pool.expire-snapshots.queue-capacity", "1");
      overrideEngine.open(overrideProps);
      Map<String, ?> processesMap = extractProcessesMap(overrideEngine);

      // Non-LocalProcess rejected cleanly without adding to processes
      TableProcess nonLocal =
          stubTableProcess(
              dummyRuntime(),
              overrideEngine,
              IcebergActions.EXPIRE_SNAPSHOTS,
              Collections.emptyMap());
      assertThrows(
          RemoteSubmitRejectedBeforeDispatchException.class,
          () -> overrideEngine.submitTableProcess(nonLocal));
      assertEquals(0, processesMap.size());

      // 1 active + 1 queued on expire-snapshots pool
      overrideEngine.submitTableProcess(
          localProcess(
              dummyRuntime(),
              overrideEngine,
              "expire-snapshots",
              () -> {
                customStarted.countDown();
                awaitQuietly(customRelease);
              }));
      assertTrue(customStarted.await(5, TimeUnit.SECONDS), "Custom pool worker should start");
      overrideEngine.submitTableProcess(
          localProcess(dummyRuntime(), overrideEngine, "expire-snapshots", () -> {}));
      assertEquals(2, processesMap.size());

      AtomicBoolean customRejectedRan = new AtomicBoolean(false);
      assertThrows(
          RemoteSubmitRejectedBeforeDispatchException.class,
          () ->
              overrideEngine.submitTableProcess(
                  localProcess(
                      dummyRuntime(),
                      overrideEngine,
                      "expire-snapshots",
                      () -> customRejectedRan.set(true))));
      assertFalse(customRejectedRan.get());
      assertEquals(2, processesMap.size());

      // Independent default pool remains available despite expire-snapshots saturation
      String defaultId =
          overrideEngine.submitTableProcess(
              localProcess(dummyRuntime(), overrideEngine, "default", () -> {}));
      assertNotNull(defaultId);
      assertEquals(3, processesMap.size());
    } finally {
      customRelease.countDown();
      overrideEngine.close();
    }

    // Closed engine rejects without adding to processes
    Map<String, ?> closedProcesses = extractProcessesMap(overrideEngine);
    int sizeAfterClose = closedProcesses.size();
    assertThrows(
        RemoteSubmitRejectedBeforeDispatchException.class,
        () ->
            overrideEngine.submitTableProcess(
                localProcess(dummyRuntime(), overrideEngine, "default", () -> {})));
    assertEquals(sizeAfterClose, closedProcesses.size());

    // 3. Canceling a queued task immediately reclaims its bounded queue slot (S-04) & open(null)
    LocalExecutionEngine reclaimEngine = new LocalExecutionEngine();
    CountDownLatch taskAStarted = new CountDownLatch(1);
    CountDownLatch taskARelease = new CountDownLatch(1);
    CountDownLatch taskCDone = new CountDownLatch(1);
    AtomicBoolean taskBRan = new AtomicBoolean(false);
    try {
      reclaimEngine.open(null);
      Map<String, String> singleSlotProps = new HashMap<>();
      singleSlotProps.put("pool.default.thread-count", "1");
      singleSlotProps.put("pool.default.queue-capacity", "1");
      reclaimEngine.open(singleSlotProps);

      reclaimEngine.submitTableProcess(
          localProcess(
              dummyRuntime(),
              reclaimEngine,
              "default",
              () -> {
                taskAStarted.countDown();
                awaitQuietly(taskARelease);
              }));
      assertTrue(taskAStarted.await(5, TimeUnit.SECONDS), "Task A should start");

      TableProcess taskB =
          localProcess(dummyRuntime(), reclaimEngine, "default", () -> taskBRan.set(true));
      String idB = reclaimEngine.submitTableProcess(taskB);
      assertEquals(ProcessStatus.CANCELED, reclaimEngine.tryCancelTableProcess(taskB, idB));

      // Queue slot freed immediately upon cancel so Task C is admitted while Task A is still
      // running
      String idC =
          reclaimEngine.submitTableProcess(
              localProcess(dummyRuntime(), reclaimEngine, "default", taskCDone::countDown));
      taskARelease.countDown();
      assertTrue(taskCDone.await(5, TimeUnit.SECONDS), "Task C should execute");
      waitForProcessStatus(reclaimEngine, idC, ProcessStatus.SUCCESS, 5000L);
      assertEquals(ProcessStatus.CANCELED, reclaimEngine.getStatus(idB));
      assertFalse(taskBRan.get());
    } finally {
      taskARelease.countDown();
      reclaimEngine.close();
    }
  }

  @Test
  public void testExternalTableMetadataSyncerSyncFencedContracts() {
    AtomicInteger unfencedSyncCalls = new AtomicInteger(0);
    ExternalTableMetadataSyncer defaultSyncer = snapshot -> unfencedSyncCalls.incrementAndGet();

    ExternalTableMetadataSnapshot snapshot =
        ExternalTableMetadataSnapshot.builder(
                ServerTableIdentifier.of(101L, "cat", "db", "tbl", TableFormat.PAIMON))
            .tableLocation("/tmp/cat/db/tbl")
            .build();

    assertThrows(
        UnsupportedOperationException.class, () -> defaultSyncer.syncFenced(101L, 7L, snapshot));
    assertEquals(
        0,
        unfencedSyncCalls.get(),
        "Default syncFenced must fail closed and never delegate to unfenced sync()");

    // Verify 0 SPI providers registered in amoro-common -> syncFencedWithRegistered throws
    assertThrows(
        IllegalStateException.class,
        () -> ExternalTableMetadataSyncer.syncFencedWithRegistered(101L, 7L, snapshot));
  }

  private static void assertPlanInvariantRejected(
      Constructor<TableActionPlan> ctor,
      TableActionPlan.PlanStatus status,
      ExecutionMode mode,
      ActionDescriptor descriptor,
      TableVersionStamp pinnedVersion,
      boolean requiresCentralCommit,
      List<StagedTaskDescriptor<?, ?, ?>> tasks,
      ExternalAsyncJobSpec externalJobSpec,
      LocalMaintenanceSpec localMaintenanceSpec) {
    InvocationTargetException ex =
        assertThrows(
            InvocationTargetException.class,
            () ->
                ctor.newInstance(
                    status,
                    mode,
                    descriptor,
                    pinnedVersion,
                    1L,
                    requiresCentralCommit,
                    tasks,
                    externalJobSpec,
                    localMaintenanceSpec,
                    null,
                    null,
                    0,
                    null),
            "Expected structural invariant rejection for status=" + status + ", mode=" + mode);
    assertTrue(
        ex.getCause() instanceof IllegalArgumentException,
        "Expected IllegalArgumentException cause, got " + ex.getCause());
  }

  @SuppressWarnings("unchecked")
  private static Map<String, ?> extractProcessesMap(LocalExecutionEngine engine) throws Exception {
    Field processesField = LocalExecutionEngine.class.getDeclaredField("processes");
    processesField.setAccessible(true);
    return (ConcurrentHashMap<String, ?>) processesField.get(engine);
  }

  private static void awaitQuietly(CountDownLatch latch) {
    try {
      latch.await(10, TimeUnit.SECONDS);
    } catch (InterruptedException ignored) {
      Thread.currentThread().interrupt();
    }
  }

  private static void waitForProcessStatus(
      LocalExecutionEngine engine, String processId, ProcessStatus expected, long timeoutMillis)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + timeoutMillis;
    while (System.currentTimeMillis() < deadline) {
      if (engine.getStatus(processId) == expected) {
        return;
      }
      Thread.sleep(10L);
    }
    assertEquals(expected, engine.getStatus(processId));
  }

  private static void sendHttpResponse(HttpExchange exchange, int statusCode, String body) {
    try {
      byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
      exchange.getResponseHeaders().set("Content-Type", "application/json");
      exchange.sendResponseHeaders(statusCode, bytes.length);
      try (OutputStream os = exchange.getResponseBody()) {
        os.write(bytes);
      }
    } catch (Exception e) {
      throw new RuntimeException(e);
    } finally {
      exchange.close();
    }
  }

  private static FormatPendingInput stubPendingInput(int fileCount, long fileSize) {
    return new FormatPendingInput() {
      @Override
      public long getDataFileSize() {
        return fileSize;
      }

      @Override
      public int getDataFileCount() {
        return fileCount;
      }

      @Override
      public int getHealthScore() {
        return 80;
      }

      @Override
      public int getTotalFileCount() {
        return fileCount;
      }

      @Override
      public long getTotalFileSize() {
        return fileSize;
      }
    };
  }

  private static FormatTableAnalysis stubAnalysis(int fileCount, long fileSize) {
    FormatPendingInput pendingInput = stubPendingInput(fileCount, fileSize);
    TableAnalysisKey key =
        new TableAnalysisKey("1", TableFormat.ICEBERG, 10L, -1L, 1L, "cfg", "v1", -1L, 0L);
    TableHealthDetails details =
        new TableHealthDetails(
            "v1",
            10L,
            -1L,
            1L,
            "cfg",
            "eval-1",
            Collections.emptyList(),
            Collections.emptyMap(),
            Collections.emptyList());
    return new FormatTableAnalysis() {
      @Override
      public TableAnalysisKey key() {
        return key;
      }

      @Override
      public FormatPendingInput pendingInput() {
        return pendingInput;
      }

      @Override
      public TableHealthDetails healthDetails() {
        return details;
      }
    };
  }

  private static TableProcess stubTableProcess(
      TableRuntime runtime, ExecuteEngine engine, Action action, Map<String, String> parameters) {
    return new TableProcess(runtime, engine) {
      @Override
      public Action getAction() {
        return action;
      }

      @Override
      public Map<String, String> getProcessParameters() {
        return parameters;
      }

      @Override
      public Map<String, String> getSummary() {
        return Collections.emptyMap();
      }
    };
  }

  private static TableProcess localProcess(
      TableRuntime runtime, LocalExecutionEngine engine, String tag, Runnable runnable) {
    return new LocalStubTableProcess(runtime, engine, tag, runnable);
  }

  private static final class LocalStubTableProcess extends TableProcess implements LocalProcess {
    private final String tag;
    private final Runnable runnable;

    private LocalStubTableProcess(
        TableRuntime tableRuntime, ExecuteEngine engine, String tag, Runnable runnable) {
      super(tableRuntime, engine);
      this.tag = tag;
      this.runnable = runnable;
    }

    @Override
    public void run() {
      runnable.run();
    }

    @Override
    public String tag() {
      return tag;
    }

    @Override
    public Action getAction() {
      return IcebergActions.EXPIRE_SNAPSHOTS;
    }

    @Override
    public Map<String, String> getProcessParameters() {
      return Collections.emptyMap();
    }

    @Override
    public Map<String, String> getSummary() {
      return Collections.emptyMap();
    }
  }

  private static final class StubMaintainerContext implements TableMaintainerContext {
    private final Set<Long> pinnedIds;
    private final List<VersionPin> activePins;

    private StubMaintainerContext(Set<Long> pinnedIds, List<VersionPin> activePins) {
      this.pinnedIds = pinnedIds;
      this.activePins = activePins;
    }

    @Override
    public TableConfiguration getTableConfiguration() {
      return null;
    }

    @Override
    public MaintainerMetrics getMetrics() {
      return null;
    }

    @Override
    public OptimizingInfo getOptimizingInfo() {
      return null;
    }

    @Override
    public Set<String> getHiveLocationPaths() {
      return Collections.emptySet();
    }

    @Override
    public Set<Long> getPinnedVersionIds() {
      return pinnedIds;
    }

    @Override
    public List<VersionPin> getActiveVersionPins() {
      return activePins == null ? TableMaintainerContext.super.getActiveVersionPins() : activePins;
    }
  }

  private static class MinimalFormatLifecyclePlugin implements FormatLifecyclePlugin {
    private final Map<TableFormat, Set<TableActionClass>> supportedActions;

    private MinimalFormatLifecyclePlugin(Map<TableFormat, Set<TableActionClass>> supportedActions) {
      this.supportedActions = supportedActions;
    }

    @Override
    public String name() {
      return "minimal-test-plugin";
    }

    @Override
    public void open(Map<String, String> properties) {}

    @Override
    public void close() {}

    @Override
    public Set<TableFormat> supportedFormats() {
      return supportedActions.keySet();
    }

    @Override
    public Set<TableActionClass> supportedActionClasses(TableFormat format) {
      return supportedActions.getOrDefault(format, Collections.emptySet());
    }

    @Override
    public TableActionEvaluation evaluate(ActionEvalContext context) {
      return null;
    }

    @Override
    public TableActionPlan plan(ActionPlanContext context) {
      return null;
    }

    @Override
    public Optional<TableOptimizingCommitter> createCommitter(ActionCommitContext context) {
      return Optional.empty();
    }
  }

  private static final class DummyStagedTask extends StagedTaskDescriptor<String, String, String> {
    private DummyStagedTask(long tableId) {
      super(tableId, "in", new HashMap<>());
    }

    @Override
    protected void calculateSummary() {}

    @Override
    protected String deserializeOutput(byte[] outputBytes) {
      return "";
    }

    @Override
    public TaskMetricsSummary toMetricsSummary() {
      return null;
    }
  }

  private static TableRuntime dummyRuntime() {
    ServerTableIdentifier id =
        ServerTableIdentifier.of(1L, "cat", "db", "tbl", TableFormat.ICEBERG);
    return new TableRuntime() {
      @Override
      public List<? extends TableProcessStore> getProcessStates() {
        return Collections.emptyList();
      }

      @Override
      public List<? extends TableProcessStore> getProcessStates(Action action) {
        return Collections.emptyList();
      }

      @Override
      public String getGroupName() {
        return "default";
      }

      @Override
      public ServerTableIdentifier getTableIdentifier() {
        return id;
      }

      @Override
      public AmoroTable<?> loadTable() {
        return null;
      }

      @Override
      public TableConfiguration getTableConfiguration() {
        return new TableConfiguration();
      }

      @Override
      public Map<String, String> getTableConfig() {
        return Collections.emptyMap();
      }

      @Override
      public <T> T getState(StateKey<T> key) {
        return key.getDefaultValue();
      }

      @Override
      public <T> void updateState(StateKey<T> key, Function<T, T> updater) {}

      @Override
      public void registerMetric(MetricRegistry metricRegistry) {}

      @Override
      public void unregisterMetric() {}
    };
  }
}
