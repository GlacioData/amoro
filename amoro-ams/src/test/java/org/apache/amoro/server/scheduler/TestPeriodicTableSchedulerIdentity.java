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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.ServerTableIdentifier;
import org.apache.amoro.TableFormat;
import org.apache.amoro.TableRuntime;
import org.apache.amoro.server.table.TableService;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

class TestPeriodicTableSchedulerIdentity {
  @Test
  void skipsStaleQueuedRuntimeAndAdmitsReloadedInstanceWithSameIdentifier() throws Exception {
    ServerTableIdentifier identifier =
        ServerTableIdentifier.of(1L, "catalog", "db", "table", TableFormat.ICEBERG);
    TableRuntime stale = runtime(identifier);
    TableRuntime reloaded = runtime(identifier);
    TableRuntime blocker =
        runtime(ServerTableIdentifier.of(2L, "catalog", "db", "blocker", TableFormat.ICEBERG));
    TableService service = mock(TableService.class);
    AtomicReference<TableRuntime> current = new AtomicReference<>(stale);
    when(service.getRuntime(1L)).thenAnswer(invocation -> current.get());
    when(service.getRuntime(2L)).thenReturn(blocker);

    CountDownLatch workerStarted = new CountDownLatch(1);
    CountDownLatch releaseWorker = new CountDownLatch(1);
    CountDownLatch reloadedRan = new CountDownLatch(1);
    List<TableRuntime> executed = new CopyOnWriteArrayList<>();
    PeriodicTableScheduler scheduler =
        new PeriodicTableScheduler(service, 1) {
          @Override
          protected long getExecutorDelay() {
            return 0;
          }

          @Override
          protected long getNextExecutingTime(TableRuntime runtime) {
            return 0;
          }

          @Override
          protected boolean enabled(TableRuntime runtime) {
            return !executed.contains(runtime);
          }

          @Override
          protected void execute(TableRuntime runtime) {
            executed.add(runtime);
            if (runtime == blocker) {
              workerStarted.countDown();
              try {
                assertTrue(releaseWorker.await(10, TimeUnit.SECONDS));
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
              }
            } else if (runtime == reloaded) {
              reloadedRan.countDown();
            }
          }
        };
    try {
      scheduler.scheduleIfNecessary(blocker, 0);
      assertTrue(workerStarted.await(10, TimeUnit.SECONDS));
      scheduler.scheduleIfNecessary(stale, 0);
      current.set(reloaded);
      scheduler.scheduleIfNecessary(reloaded, 0);
      releaseWorker.countDown();
      assertTrue(reloadedRan.await(10, TimeUnit.SECONDS));
      assertEquals(Collections.singletonList(reloaded), executed.subList(1, executed.size()));
    } finally {
      releaseWorker.countDown();
      scheduler.gracefulShutdown();
    }
  }

  @Test
  void cancelsAndEvictsDelayedFutureWhenRuntimeIsRemoved() throws Exception {
    TableRuntime table =
        runtime(ServerTableIdentifier.of(1L, "catalog", "db", "table", TableFormat.ICEBERG));
    TableService service = mock(TableService.class);
    when(service.getRuntime(1L)).thenReturn(table);
    long delay = TimeUnit.HOURS.toMillis(1);
    PeriodicTableScheduler scheduler =
        new PeriodicTableScheduler(service, 1) {
          @Override
          protected long getExecutorDelay() {
            return delay;
          }

          @Override
          protected long getNextExecutingTime(TableRuntime runtime) {
            return delay;
          }

          @Override
          protected boolean enabled(TableRuntime runtime) {
            return true;
          }

          @Override
          protected void execute(TableRuntime runtime) {
            throw new AssertionError("The delayed task should never execute");
          }
        };
    Field executorField = PeriodicTableScheduler.class.getDeclaredField("executor");
    executorField.setAccessible(true);
    ScheduledThreadPoolExecutor executor =
        (ScheduledThreadPoolExecutor) executorField.get(scheduler);
    try {
      scheduler.handleTableAdded(null, table);
      Future<?> pending = (Future<?>) executor.getQueue().element();

      scheduler.handleTableRemoved(table);
      assertTrue(pending.isCancelled());
      assertTrue(executor.getQueue().isEmpty());

      // The service can still report the removed runtime while its removal handler is running.
      scheduler.scheduleIfNecessary(table, delay);
      assertTrue(executor.getQueue().isEmpty());

      scheduler.handleTableAdded(null, table);
      assertEquals(1, executor.getQueue().size());
      scheduler.handleTableRemoved(table);
    } finally {
      executor.shutdownNow();
      scheduler.gracefulShutdown();
    }
  }

  private static TableRuntime runtime(ServerTableIdentifier identifier) {
    TableRuntime runtime = mock(TableRuntime.class);
    when(runtime.getTableIdentifier()).thenReturn(identifier);
    return runtime;
  }
}
