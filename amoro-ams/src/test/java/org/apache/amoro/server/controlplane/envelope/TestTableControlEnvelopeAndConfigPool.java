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

package org.apache.amoro.server.controlplane.envelope;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.ThreadMXBean;
import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.Either;
import org.apache.amoro.controlplane.TransitionResult;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler;
import org.apache.amoro.server.controlplane.scheduler.SingleFlightMailBoxScheduler.ReconcileResult;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

class TestTableControlEnvelopeAndConfigPool {
  @Test
  void sharesTwentyProfilesAcrossOneHundredThousandTablesWithinHeapBudget() {
    int tableCount = 100_000;
    int templateCount = 20;
    byte format = new FormatCodeRegistry().register("PAIMON");
    ThreadMXBean heap = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    assertTrue(heap.isThreadAllocatedMemorySupported());
    heap.setThreadAllocatedMemoryEnabled(true);
    long threadId = Thread.currentThread().getId();

    ConfigProfilePool pool = new ConfigProfilePool();
    List<Map<String, String>> templates = new ArrayList<>();
    String[] groupNames = new String[templateCount];
    long configBefore = heap.getThreadAllocatedBytes(threadId);
    for (int i = 0; i < templateCount; i++) {
      Map<String, String> properties = new HashMap<>();
      properties.put("self-optimizing.enabled", "true");
      properties.put("self-optimizing.target-size", String.valueOf(i * 1024));
      templates.add(properties);
      groupNames[i] = new String("shared-group");
      pool.intern(properties);
    }
    long configBytes = heap.getThreadAllocatedBytes(threadId) - configBefore;

    long before = heap.getThreadAllocatedBytes(threadId);
    TableControlEnvelope[] tables = new TableControlEnvelope[tableCount];
    for (int i = 0; i < tableCount; i++) {
      TableControlEnvelope table = new TableControlEnvelope(i, format);
      table.setConfigProfileId(pool.intern(templates.get(i % templateCount)));
      table.setGroupName(groupNames[i % templateCount]);
      tables[i] = table;
    }
    long tableBytes = heap.getThreadAllocatedBytes(threadId) - before;
    long schedulerBytes;
    try (SingleFlightMailBoxScheduler scheduler =
        new SingleFlightMailBoxScheduler(
            1,
            envelope -> Either.right(ReconcileResult.of(TransitionResult.COMPLETED)),
            () -> 0L,
            new long[] {TimeUnit.SECONDS.toNanos(3)})) {
      long schedulerBefore = heap.getThreadAllocatedBytes(threadId);
      for (TableControlEnvelope table : tables) {
        if (!scheduler.register(table) || !scheduler.wakeUp(table, TimeUnit.HOURS.toNanos(1))) {
          throw new AssertionError("Unable to register envelope " + table.getTableId());
        }
      }
      schedulerBytes = heap.getThreadAllocatedBytes(threadId) - schedulerBefore;
      assertEquals(tableCount, scheduler.envelopeCount());
      assertEquals(tableCount, scheduler.queuedCount());
    }
    // Include the registry, heap array and transient allocation in the cohort's upper bound.
    long totalBytes = tableBytes + configBytes + schedulerBytes;
    System.out.printf(
        "100,000 envelopes, profiles, registry entries and heap slots allocated %,d bytes (%.2f B/table), "
            + "profile setup allocated %,d bytes%n",
        totalBytes, (double) totalBytes / tableCount, configBytes);
    assertTrue(totalBytes <= 64_000_000L, "Allocated bytes: " + totalBytes);
    assertTrue(totalBytes <= 512L * tableCount, "Allocated bytes: " + totalBytes);
    assertTrue(configBytes < 1_000_000L, "Config bytes: " + configBytes);
    assertEquals(templateCount, pool.uniqueProfileCount());
    for (int i = 0; i < templateCount; i++) {
      pool.release(tables[i].getConfigProfileId());
    }
    assertEquals(templateCount, pool.uniqueProfileCount());
    String sharedGroup = tables[0].getGroupName();
    for (TableControlEnvelope table : tables) {
      assertSame(sharedGroup, table.getGroupName());
      pool.release(table.getConfigProfileId());
    }
    assertEquals(0, pool.uniqueProfileCount());
  }

  @Test
  void internsImmutableSortedSnapshotsAndNeverReusesReleasedIds() {
    ConfigProfilePool pool = new ConfigProfilePool();
    Map<String, String> input = new HashMap<>();
    input.put("z", "last");
    input.put("a", "first");
    int id = pool.intern(input);
    int duplicate = pool.intern(new HashMap<>(input));
    assertEquals(id, duplicate);
    input.clear();
    Map<String, String> snapshot = pool.resolve(id);
    assertEquals(Arrays.asList("a", "z"), new ArrayList<>(snapshot.keySet()));
    assertThrows(UnsupportedOperationException.class, () -> snapshot.put("extra", "value"));
    pool.release(id);
    assertSame(snapshot, pool.resolve(duplicate));
    pool.release(duplicate);
    assertThrows(IllegalArgumentException.class, () -> pool.resolve(id));
    assertTrue(pool.intern(snapshot) > id);
    assertEquals(0, pool.intern(Collections.emptyMap()));
    pool.release(0);
    assertTrue(pool.resolve(0).isEmpty());
  }

  @Test
  void keepsOneSharedProfileUntilAllConcurrentOwnersRelease() throws Exception {
    ConfigProfilePool pool = new ConfigProfilePool();
    Map<String, String> properties = Collections.singletonMap("option", "value");
    CountDownLatch interned = new CountDownLatch(8);
    CountDownLatch release = new CountDownLatch(1);
    ExecutorService callers = Executors.newFixedThreadPool(8);
    List<Future<Integer>> profileIds = new ArrayList<>();
    try {
      for (int i = 0; i < 8; i++) {
        profileIds.add(
            callers.submit(
                () -> {
                  int profile = pool.intern(new HashMap<>(properties));
                  interned.countDown();
                  try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                    assertEquals(properties, pool.resolve(profile));
                    return profile;
                  } finally {
                    pool.release(profile);
                  }
                }));
      }
      assertTrue(interned.await(10, TimeUnit.SECONDS));
      assertEquals(1, pool.uniqueProfileCount());
      release.countDown();
      int expected = profileIds.get(0).get(10, TimeUnit.SECONDS);
      for (Future<Integer> id : profileIds) {
        assertEquals(expected, id.get(10, TimeUnit.SECONDS).intValue());
      }
      assertEquals(0, pool.uniqueProfileCount());
    } finally {
      release.countDown();
      callers.shutdownNow();
    }
  }

  @Test
  void registersBuiltInAndCustomFormatsUpToByteCapacity() {
    FormatCodeRegistry registry = new FormatCodeRegistry();
    Set<String> registered = new HashSet<>();
    for (TableFormat format : TableFormat.values()) {
      registered.add(format.name());
      assertEquals(format.name(), registry.resolve(registry.register(format.name())));
    }
    assertEquals("HUDI", registry.resolve(registry.register("HUDI")));
    byte lance = registry.register("LANCE");
    assertEquals(lance, registry.register(new String("LANCE")));
    assertEquals("LANCE", registry.resolve(lance));

    registered.add("HUDI");
    registered.add("LANCE");
    int formats = registered.size();
    while (formats < 127) {
      assertEquals(formats + 1, registry.register("CUSTOM_" + formats));
      formats++;
    }
    assertThrows(IllegalStateException.class, () -> registry.register("ONE_TOO_MANY"));
    assertEquals(lance, registry.register("LANCE"));
  }

  @Test
  void tracksActionBitsAndBothVersionDomainsIndependently() {
    TableControlEnvelope table = new TableControlEnvelope(1L, (byte) 1);
    assertTrue(table.getPhase().isIdle());
    assertFalse(table.getPhase().isBusy());
    table.setPhase(ControlPhase.RECONCILING_COMMIT);
    assertTrue(table.getPhase().isBusy());
    assertTrue(table.getPhase().isCommitPhase());
    assertEquals(1L, table.incrementSpecGeneration());
    assertEquals(2L, table.incrementSpecGeneration());

    for (TableActionClass action : TableActionClass.values()) {
      table.markActionActive(action);
    }
    for (TableActionClass action : TableActionClass.values()) {
      assertTrue(table.isActionActive(action));
      table.clearActionActive(action);
      assertFalse(table.isActionActive(action));
    }

    assertFalse(table.hasVersionChanged());
    table.observeVersions(7L, -1L);
    assertTrue(table.hasVersionChanged());
    table.reconcileVersions(7L, -1L);
    assertFalse(table.hasVersionChanged());
    table.observeVersions(7L, 2L);
    assertTrue(table.hasVersionChanged());
    table.reconcileVersions(7L, 2L);
    assertFalse(table.hasVersionChanged());
  }
}
