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

package org.apache.amoro.server.dashboard.utils;

import org.apache.amoro.BasicTableTestHelper;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableTestHelper;
import org.apache.amoro.api.OptimizerRegisterInfo;
import org.apache.amoro.api.OptimizingTask;
import org.apache.amoro.api.OptimizingTaskId;
import org.apache.amoro.api.OptimizingTaskResult;
import org.apache.amoro.catalog.BasicCatalogTestHelper;
import org.apache.amoro.catalog.CatalogTestHelper;
import org.apache.amoro.io.MixedDataTestHelpers;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.TableOptimizing;
import org.apache.amoro.server.AmoroServiceConstants;
import org.apache.amoro.server.optimizing.OptimizingTaskMeta;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.server.table.AMSTableTestBase;
import org.apache.amoro.server.table.DefaultTableRuntime;
import org.apache.amoro.shade.guava32.com.google.common.collect.Lists;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.amoro.utils.SerializationUtil;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.data.Record;
import org.junit.Assert;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@RunWith(Parameterized.class)
public class TestOptimizingUtil extends AMSTableTestBase {
  public TestOptimizingUtil(CatalogTestHelper catalogTestHelper, TableTestHelper tableTestHelper) {
    super(catalogTestHelper, tableTestHelper, true);
  }

  @Parameterized.Parameters(name = "{0}, {1}")
  public static Object[] parameters() {
    return new Object[][] {
      {new BasicCatalogTestHelper(TableFormat.ICEBERG), new BasicTableTestHelper(false, true)}
    };
  }

  @Test
  public void testCalculateQuotaOccupy() throws InterruptedException {
    long endTime = System.currentTimeMillis();
    long startTime = endTime - AmoroServiceConstants.QUOTA_LOOK_BACK_TIME;

    Assertions.assertEquals(0, OptimizingUtil.calculateQuotaOccupy(null, null, startTime, endTime));

    initTableWithFiles();
    String group = defaultResourceGroup().getName();
    String token =
        optimizingService()
            .authenticate(
                new OptimizerRegisterInfo()
                    .setGroupName(group)
                    .setThreadCount(1)
                    .setStartTime(System.currentTimeMillis())
                    .setProperties(Collections.emptyMap()));
    OptimizingTask polled;
    long deadline = System.currentTimeMillis() + 10_000L;
    do {
      polled = optimizingService().pollTask(token, 0);
      if (polled == null) {
        Thread.sleep(25L);
      }
    } while (polled == null && System.currentTimeMillis() < deadline);
    Assert.assertNotNull(polled);
    OptimizingTaskId taskId = polled.getTaskId();
    optimizingService().ackTask(token, 0, taskId);
    TaskRuntime<?> task =
        optimizingService().listTasks(group).stream()
            .filter(current -> taskId.equals(current.getTaskId()))
            .findFirst()
            .orElseThrow(() -> new AssertionError("Missing dispatched task"));
    Assert.assertEquals(TaskRuntime.Status.ACKED, task.getStatus());
    optimizingService().completeTask(token, buildOptimizingTaskResult(taskId, 0));
    Assert.assertEquals(TaskRuntime.Status.SUCCESS, task.getStatus());

    List<TaskRuntime.TaskQuota> quotas = new ArrayList<>();
    TaskRuntime.TaskQuota quota = task.getCurrentQuota();
    quotas.add(quota);
    Assertions.assertTrue(
        OptimizingUtil.calculateQuotaOccupy(null, quotas, startTime, endTime) > 0);

    List<OptimizingTaskMeta> tasks = new ArrayList<>();
    OptimizingTaskMeta taskMeta = new OptimizingTaskMeta();
    taskMeta.setStatus(TaskRuntime.Status.ACKED);
    taskMeta.setStartTime(endTime - 2000);
    taskMeta.setCostTime(1000);
    tasks.add(taskMeta);
    Assertions.assertEquals(
        1000, OptimizingUtil.calculateQuotaOccupy(tasks, null, startTime, endTime));

    Assertions.assertTrue(
        OptimizingUtil.calculateQuotaOccupy(tasks, quotas, startTime, endTime)
            > OptimizingUtil.calculateQuotaOccupy(null, quotas, startTime, endTime));
    Assertions.assertTrue(
        OptimizingUtil.calculateQuotaOccupy(tasks, quotas, startTime, endTime)
            > OptimizingUtil.calculateQuotaOccupy(tasks, null, startTime, endTime));
  }

  protected DefaultTableRuntime initTableWithFiles() {
    MixedTable mixedTable =
        (MixedTable) tableService().loadTable(serverTableIdentifier()).originalTable();
    appendData(mixedTable.asUnkeyedTable(), 1);
    appendData(mixedTable.asUnkeyedTable(), 2);
    DefaultTableRuntime tableRuntime =
        (DefaultTableRuntime) tableService().getRuntime(serverTableIdentifier().getId());

    tableRuntime.refresh(tableService().loadTable(serverTableIdentifier()));
    return tableRuntime;
  }

  private void appendData(UnkeyedTable table, int id) {
    ArrayList<Record> newRecords =
        Lists.newArrayList(
            MixedDataTestHelpers.createRecord(
                table.schema(), id, "111", 0L, "2022-01-01T12:00:00"));
    List<DataFile> dataFiles = MixedDataTestHelpers.writeBaseStore(table, 0L, newRecords, false);
    AppendFiles appendFiles = table.newAppend();
    dataFiles.forEach(appendFiles::appendFile);
    appendFiles.commit();
  }

  private OptimizingTaskResult buildOptimizingTaskResult(OptimizingTaskId taskId, int threadId) {
    TableOptimizing.OptimizingOutput output = new RewriteFilesOutput(null, null, null);
    OptimizingTaskResult optimizingTaskResult = new OptimizingTaskResult(taskId, threadId);
    optimizingTaskResult.setTaskOutput(SerializationUtil.simpleSerialize(output));
    return optimizingTaskResult;
  }
}
