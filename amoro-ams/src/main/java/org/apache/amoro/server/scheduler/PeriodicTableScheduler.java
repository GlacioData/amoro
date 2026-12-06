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

package org.apache.amoro.server.scheduler;

import org.apache.amoro.Action;
import org.apache.amoro.AmoroTable;
import org.apache.amoro.IcebergActions;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.config.TableConfiguration;
import org.apache.amoro.server.optimizing.OptimizingStatus;
import org.apache.amoro.server.table.RuntimeHandlerChain;
import org.apache.amoro.server.table.TableService;
import org.apache.amoro.shade.guava32.com.google.common.collect.MapMaker;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public abstract class PeriodicTableScheduler extends RuntimeHandlerChain {

  protected final Logger logger = LoggerFactory.getLogger(getClass());

  protected static final long START_DELAY = 10 * 1000L;

  private final IdentityHashMap<TableRuntime, ScheduledFuture<?>> scheduledFutures =
      new IdentityHashMap<>();
  // Removal handlers can run before the service drops its runtime reference. Weak identity keys
  // prevent rescheduling in that window without retaining removed runtimes.
  private final Set<TableRuntime> removedRuntimes =
      Collections.newSetFromMap(new MapMaker().weakKeys().makeMap());
  private final Action action;
  private final ScheduledThreadPoolExecutor executor;
  private final TableService tableService;

  protected PeriodicTableScheduler(Action action, TableService tableService, int poolSize) {
    this.action = action;
    this.tableService = tableService;
    this.executor =
        new ScheduledThreadPoolExecutor(
            poolSize,
            new ThreadFactoryBuilder()
                .setDaemon(false)
                .setNameFormat("async-" + getThreadName() + "-%d")
                .build());
    executor.setRemoveOnCancelPolicy(true);
  }

  protected PeriodicTableScheduler(TableService tableService, int poolSize) {
    this(IcebergActions.SYSTEM, tableService, poolSize);
  }

  @Override
  protected void initHandler(List<TableRuntime> tableRuntimeList) {
    tableRuntimeList.stream()
        .filter(this::enabled)
        .forEach(tableRuntime -> scheduleTableExecution(tableRuntime, getStartDelay(tableRuntime)));

    logger.info("Table executor {} initialized", getClass().getSimpleName());
  }

  private void scheduleTableExecution(TableRuntime tableRuntime, long delay) {
    synchronized (scheduledFutures) {
      if (executor.isShutdown()
          || removedRuntimes.contains(tableRuntime)
          || scheduledFutures.containsKey(tableRuntime)) {
        return;
      }
      ScheduledExecution task = new ScheduledExecution(tableRuntime);
      task.future = executor.schedule(task, delay, TimeUnit.MILLISECONDS);
      scheduledFutures.put(tableRuntime, task.future);
    }
    logger.debug(
        "Scheduled execution for table {} with delay {} ms",
        tableRuntime.getTableIdentifier(),
        delay);
  }

  protected final void scheduleIfNecessary(TableRuntime tableRuntime, long millisecondsTime) {
    if (isExecutable(tableRuntime)) {
      scheduleTableExecution(tableRuntime, millisecondsTime);
    }
  }

  protected abstract long getNextExecutingTime(TableRuntime tableRuntime);

  protected abstract boolean enabled(TableRuntime tableRuntime);

  protected abstract void execute(TableRuntime tableRuntime);

  protected String getThreadName() {
    return String.join("-", StringUtils.splitByCharacterTypeCamelCase(getClass().getSimpleName()))
        .toLowerCase(Locale.ROOT);
  }

  private boolean isExecutable(TableRuntime tableRuntime) {
    return tableService.getRuntime(tableRuntime.getTableIdentifier().getId()) == tableRuntime
        && enabled(tableRuntime);
  }

  @Override
  public void handleConfigChanged(TableRuntime tableRuntime, TableConfiguration originalConfig) {
    // DO nothing by default
  }

  @Override
  public void handleTableRemoved(TableRuntime tableRuntime) {
    synchronized (scheduledFutures) {
      removedRuntimes.add(tableRuntime);
      ScheduledFuture<?> future = scheduledFutures.remove(tableRuntime);
      if (future != null) {
        future.cancel(false);
      }
    }
  }

  @Override
  public void handleStatusChanged(TableRuntime tableRuntime, OptimizingStatus originalStatus) {}

  @Override
  public void handleTableAdded(AmoroTable<?> table, TableRuntime tableRuntime) {
    synchronized (scheduledFutures) {
      removedRuntimes.remove(tableRuntime);
    }
    scheduleIfNecessary(tableRuntime, getStartDelay(tableRuntime));
  }

  @Override
  protected void doDispose() {

    gracefulShutdown();
    logger.info("dispose thread pool for threads {}", getThreadName());
  }

  public void gracefulShutdown() {
    synchronized (scheduledFutures) {
      if (executor.isShutdown()) {
        return;
      }
      executor.shutdown();
    }

    try {
      // Wait for the current task to complete, with a maximum waiting time of 30 seconds.
      if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
        // If the timeout occurs, try to cancel the task that is currently being executed.
        executor.shutdownNow();

        // Wait again for the task response to be cancelled.
        if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
          logger.error("The thread pool failed to close properly.");
        }
      }
    } catch (InterruptedException e) {
      // Re-cancel the interrupt status of the current thread.
      Thread.currentThread().interrupt();
      executor.shutdownNow();
    } finally {
      synchronized (scheduledFutures) {
        scheduledFutures.clear();
      }
    }
  }

  protected abstract long getExecutorDelay();

  protected long getStartDelay() {
    return START_DELAY + getExecutorDelay();
  }

  protected long getStartDelay(TableRuntime tableRuntime) {
    return getStartDelay();
  }

  protected AmoroTable<?> loadTable(TableRuntime tableRuntime) {
    return tableService.loadTable(tableRuntime.getTableIdentifier());
  }

  public Action getAction() {
    return action;
  }

  private final class ScheduledExecution implements Runnable {
    private final TableRuntime tableRuntime;
    // Published together with the map entry before run() can acquire the monitor.
    private ScheduledFuture<?> future;

    private ScheduledExecution(TableRuntime tableRuntime) {
      this.tableRuntime = tableRuntime;
    }

    @Override
    public void run() {
      synchronized (scheduledFutures) {
        if (scheduledFutures.get(tableRuntime) != future) {
          return;
        }
      }
      try {
        if (isExecutable(tableRuntime)) {
          execute(tableRuntime);
        }
      } catch (Exception e) {
        logger.error("exception when schedule for table: {}", tableRuntime.getTableIdentifier(), e);
      } finally {
        boolean finishedCurrentFuture;
        synchronized (scheduledFutures) {
          finishedCurrentFuture = scheduledFutures.remove(tableRuntime, future);
        }
        if (finishedCurrentFuture) {
          scheduleIfNecessary(tableRuntime, getNextExecutingTime(tableRuntime));
        }
      }
    }
  }
}
