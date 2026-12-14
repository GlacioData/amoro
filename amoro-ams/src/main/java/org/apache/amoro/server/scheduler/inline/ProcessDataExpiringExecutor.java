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

package org.apache.amoro.server.scheduler.inline;

import org.apache.amoro.TableRuntime;
import org.apache.amoro.exception.RuntimeStateConflictException;
import org.apache.amoro.server.persistence.PersistentBase;
import org.apache.amoro.server.persistence.mapper.OptimizingProcessMapper;
import org.apache.amoro.server.persistence.mapper.TableProcessMapper;
import org.apache.amoro.server.process.ExecuteEngineManager;
import org.apache.amoro.server.scheduler.PeriodicTableScheduler;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.utils.SnowflakeIdGenerator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;

public class ProcessDataExpiringExecutor extends PeriodicTableScheduler {
  private static final Logger LOG = LoggerFactory.getLogger(ProcessDataExpiringExecutor.class);

  private static final int EXPIRATION_BATCH_SIZE = 500;

  private final Persistency persistency = new Persistency();
  private final long optimizingKeepTimeMs;
  private final long processKeepTimeMs;
  private final long expireIntervalMs;

  public ProcessDataExpiringExecutor(
      TableService tableService,
      Duration optimizingKeepTime,
      Duration expireInterval,
      Duration processKeepTime) {
    super(tableService, 1);
    this.optimizingKeepTimeMs = optimizingKeepTime.toMillis();
    this.processKeepTimeMs = processKeepTime.toMillis();
    this.expireIntervalMs = expireInterval.toMillis();
  }

  @Override
  protected long getNextExecutingTime(TableRuntime tableRuntime) {
    return expireIntervalMs;
  }

  @Override
  protected boolean enabled(TableRuntime tableRuntime) {
    return true;
  }

  @Override
  protected long getExecutorDelay() {
    return 0;
  }

  @Override
  protected void execute(TableRuntime tableRuntime) {
    try {
      persistency.doExpiring(tableRuntime);
    } catch (Throwable throwable) {
      LOG.error(
          "Expiring table runtimes of {} failed.", tableRuntime.getTableIdentifier(), throwable);
    }
  }

  private class Persistency extends PersistentBase {
    public void doExpiring(TableRuntime tableRuntime) {
      long tableId = tableRuntime.getTableIdentifier().getId();
      long now = System.currentTimeMillis();

      expire(tableId, SnowflakeIdGenerator.getMinSnowflakeId(now - optimizingKeepTimeMs), false);
      if (processKeepTimeMs < optimizingKeepTimeMs) {
        // Keep the parent for the longer retention window when optimizing children still exist.
        // Their process IDs must remain discoverable when that window expires.
        expire(tableId, SnowflakeIdGenerator.getMinSnowflakeId(now - processKeepTimeMs), true);
      }
    }

    private void expire(long tableId, long maxProcessId, boolean withoutOptimizingData) {
      int maxRetryTime = ExecuteEngineManager.DEFAULT_REMOTE_MAINTENANCE_MAX_RETRY_COUNT;
      long deleted;
      do {
        deleted =
            updateAs(
                TableProcessMapper.class,
                processes -> {
                  List<Long> expired =
                      processes.selectExpiredTerminalIds(
                          tableId,
                          maxProcessId,
                          maxRetryTime,
                          withoutOptimizingData,
                          EXPIRATION_BATCH_SIZE);
                  if (expired.isEmpty()) {
                    return 0;
                  }
                  if (!withoutOptimizingData) {
                    doAs(
                        OptimizingProcessMapper.class,
                        mapper -> {
                          mapper.deleteTaskRuntimesByProcessIds(tableId, expired);
                          mapper.deleteOptimizingQuotasByProcessIds(tableId, expired);
                          mapper.deleteProcessStatesByIds(tableId, expired);
                        });
                  }
                  int count =
                      processes.deleteExpiredTerminalProcesses(
                          tableId, expired, maxRetryTime, withoutOptimizingData);
                  if (count != expired.size()) {
                    // A selected parent changed concurrently. Roll back its child deletions with
                    // the
                    // rest of this batch.
                    throw new RuntimeStateConflictException(tableId, "expired_table_processes");
                  }
                  return count;
                });
      } while (deleted == EXPIRATION_BATCH_SIZE);
    }
  }
}
