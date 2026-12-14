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

package org.apache.amoro.server.controlplane.reconcile;

import static org.apache.amoro.metrics.MetricDefine.defineCounter;
import static org.apache.amoro.metrics.MetricDefine.defineGauge;

import org.apache.amoro.metrics.Counter;
import org.apache.amoro.metrics.Gauge;
import org.apache.amoro.metrics.Metric;
import org.apache.amoro.metrics.MetricDefine;
import org.apache.amoro.metrics.MetricKey;
import org.apache.amoro.metrics.MetricRegistry;
import org.apache.amoro.server.controlplane.scheduler.BoundedAsyncStagePools;

import javax.annotation.Nullable;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

/**
 * Prometheus metrics registry bridge for unified lifecycle scheduling, handoff safety windows, and
 * maintenance backpressure. Thread-safe for lock-free updates from mailbox, tracker, and executor
 * threads alongside synchronized HA register/unregister/rebuild lifecycle operations.
 */
public final class LifecycleMetrics implements AutoCloseable {

  public static final MetricDefine AMS_LIFECYCLE_REMOTE_UNKNOWN_PROCESSES =
      defineGauge("ams_lifecycle_remote_unknown_processes")
          .withDescription(
              "Current count of remote maintenance processes held in unknown submit state")
          .build();

  public static final MetricDefine AMS_LIFECYCLE_LOCAL_HANDOFF_WAIT_TABLES =
      defineGauge("ams_lifecycle_local_handoff_wait_tables")
          .withDescription(
              "Current count of tables waiting in local maintenance handoff safety window")
          .build();

  public static final MetricDefine AMS_LIFECYCLE_LOCAL_MAINTENANCE_QUEUE_DEPTH =
      defineGauge("ams_lifecycle_local_maintenance_queue_depth")
          .withDescription("Current queue depth of the local AMS maintenance execution pool")
          .build();

  public static final MetricDefine AMS_LIFECYCLE_LOCAL_MAINTENANCE_REJECTED_TOTAL =
      defineCounter("ams_lifecycle_local_maintenance_rejected_total")
          .withDescription(
              "Total number of local AMS maintenance executions rejected due to saturation")
          .build();

  public static final MetricDefine AMS_LIFECYCLE_MAINTENANCE_STARVATION_PROMOTIONS_TOTAL =
      defineCounter("ams_lifecycle_maintenance_starvation_promotions_total")
          .withDescription(
              "Total number of maintenance actions promoted due to starvation threshold")
          .build();

  private static final List<MetricDefine> ALL_DEFINITIONS =
      Collections.unmodifiableList(
          Arrays.asList(
              AMS_LIFECYCLE_REMOTE_UNKNOWN_PROCESSES,
              AMS_LIFECYCLE_LOCAL_HANDOFF_WAIT_TABLES,
              AMS_LIFECYCLE_LOCAL_MAINTENANCE_QUEUE_DEPTH,
              AMS_LIFECYCLE_LOCAL_MAINTENANCE_REJECTED_TOTAL,
              AMS_LIFECYCLE_MAINTENANCE_STARVATION_PROMOTIONS_TOTAL));

  private final AtomicLong remoteUnknownProcesses = new AtomicLong();
  private final AtomicLong localHandoffWaitTables = new AtomicLong();
  private final AtomicLong localMaintenanceQueueDepth = new AtomicLong();

  private volatile LongSupplier remoteUnknownProcessesSupplier = remoteUnknownProcesses::get;
  private volatile LongSupplier localHandoffWaitTablesSupplier = localHandoffWaitTables::get;
  private volatile LongSupplier localMaintenanceQueueDepthSupplier =
      localMaintenanceQueueDepth::get;

  private final Counter localMaintenanceRejectedTotal = new Counter();
  private final Counter maintenanceStarvationPromotionsTotal = new Counter();

  private final Map<MetricKey, Metric> registeredMetrics = new LinkedHashMap<>();
  @Nullable private final MetricRegistry configuredRegistry;
  @Nullable private MetricRegistry activeRegistry;
  @Nullable private MetricRegistry lastRegistry;

  /** Creates a standalone metrics instance registered explicitly via {@link #register}. */
  public LifecycleMetrics() {
    this.configuredRegistry = null;
  }

  /**
   * Creates a metrics instance targeting {@code registry}; call {@link #register()} to register the
   * 5 lifecycle metrics.
   */
  public LifecycleMetrics(MetricRegistry registry) {
    this.configuredRegistry = Objects.requireNonNull(registry, "registry");
    this.lastRegistry = this.configuredRegistry;
  }

  /** Registers metrics into the constructor-configured {@link MetricRegistry}. */
  public synchronized void register() {
    if (configuredRegistry == null) {
      throw new IllegalStateException("No MetricRegistry was provided at construction");
    }
    register(configuredRegistry);
  }

  /**
   * Idempotently registers all 5 lifecycle metrics on {@code targetRegistry}. If currently
   * registered on a different registry, unregisters from the previous registry first. If stale keys
   * remain from an earlier unclean shutdown on {@code targetRegistry}, they are replaced cleanly.
   */
  public synchronized void register(MetricRegistry targetRegistry) {
    Objects.requireNonNull(targetRegistry, "registry");
    if (activeRegistry == targetRegistry && !registeredMetrics.isEmpty()) {
      return;
    }
    if (activeRegistry != null) {
      unregister();
    }
    registerMetricsInto(targetRegistry);
  }

  /**
   * Unregisters only the metric instances registered by this {@code LifecycleMetrics} instance.
   * Safe to call repeatedly and safe if another HA leader instance has already replaced keys in the
   * shared registry.
   */
  public synchronized void unregister() {
    MetricRegistry registry = activeRegistry;
    if (registry == null || registeredMetrics.isEmpty()) {
      registeredMetrics.clear();
      activeRegistry = null;
      return;
    }
    synchronized (registry) {
      Map<MetricKey, Metric> current = registry.getMetrics();
      for (Map.Entry<MetricKey, Metric> entry : registeredMetrics.entrySet()) {
        if (current.get(entry.getKey()) == entry.getValue()) {
          registry.unregister(entry.getKey());
        }
      }
    }
    registeredMetrics.clear();
    activeRegistry = null;
  }

  /**
   * Resets transient gauge counters and cleanly re-registers all 5 metrics on the most recently
   * active or configured {@link MetricRegistry}.
   */
  public synchronized void rebuild() {
    MetricRegistry target = activeRegistry != null ? activeRegistry : lastRegistry;
    if (target == null) {
      throw new IllegalStateException("No MetricRegistry available to rebuild lifecycle metrics");
    }
    rebuild(target);
  }

  /**
   * Unregisters any prior or stale lifecycle registrations, resets transient gauge counts to zero,
   * and re-registers all 5 metrics on {@code targetRegistry} for HA leadership cycles.
   */
  public synchronized void rebuild(MetricRegistry targetRegistry) {
    Objects.requireNonNull(targetRegistry, "registry");
    unregister();
    resetTransientGauges();
    registerMetricsInto(targetRegistry);
  }

  /** Returns {@code true} if all lifecycle metrics are currently registered. */
  public synchronized boolean isRegistered() {
    return activeRegistry != null && !registeredMetrics.isEmpty();
  }

  @Override
  public synchronized void close() {
    unregister();
    resetTransientGauges();
  }

  /** Binds local maintenance queue depth and rejection callbacks to {@code pools}. */
  public void bind(BoundedAsyncStagePools pools) {
    Objects.requireNonNull(pools, "pools");
    bindLocalMaintenanceQueueDepth(pools::localMaintenanceQueueDepth);
    pools.setLocalMaintenanceRejectionHook(this::recordLocalMaintenanceRejected);
  }

  /** Binds an {@link IntSupplier} providing {@code ams_lifecycle_local_maintenance_queue_depth}. */
  public void bindLocalMaintenanceQueueDepth(@Nullable IntSupplier queueDepthSupplier) {
    bindLocalMaintenanceQueueDepth(
        queueDepthSupplier == null ? null : (LongSupplier) queueDepthSupplier::getAsInt);
  }

  /** Binds a {@link LongSupplier} providing {@code ams_lifecycle_local_maintenance_queue_depth}. */
  public void bindLocalMaintenanceQueueDepth(@Nullable LongSupplier queueDepthSupplier) {
    this.localMaintenanceQueueDepthSupplier =
        queueDepthSupplier == null ? localMaintenanceQueueDepth::get : queueDepthSupplier;
  }

  /** Binds an {@link IntSupplier} providing {@code ams_lifecycle_remote_unknown_processes}. */
  public void bindRemoteUnknownProcesses(@Nullable IntSupplier unknownProcessesSupplier) {
    bindRemoteUnknownProcesses(
        unknownProcessesSupplier == null
            ? null
            : (LongSupplier) unknownProcessesSupplier::getAsInt);
  }

  /** Binds a {@link LongSupplier} providing {@code ams_lifecycle_remote_unknown_processes}. */
  public void bindRemoteUnknownProcesses(@Nullable LongSupplier unknownProcessesSupplier) {
    this.remoteUnknownProcessesSupplier =
        unknownProcessesSupplier == null ? remoteUnknownProcesses::get : unknownProcessesSupplier;
  }

  /** Binds an {@link IntSupplier} providing {@code ams_lifecycle_local_handoff_wait_tables}. */
  public void bindLocalHandoffWaitTables(@Nullable IntSupplier handoffWaitTablesSupplier) {
    bindLocalHandoffWaitTables(
        handoffWaitTablesSupplier == null
            ? null
            : (LongSupplier) handoffWaitTablesSupplier::getAsInt);
  }

  /** Binds a {@link LongSupplier} providing {@code ams_lifecycle_local_handoff_wait_tables}. */
  public void bindLocalHandoffWaitTables(@Nullable LongSupplier handoffWaitTablesSupplier) {
    this.localHandoffWaitTablesSupplier =
        handoffWaitTablesSupplier == null ? localHandoffWaitTables::get : handoffWaitTablesSupplier;
  }

  public void setRemoteUnknownProcesses(long count) {
    requireNonNegative(count, "count");
    remoteUnknownProcesses.set(count);
    remoteUnknownProcessesSupplier = remoteUnknownProcesses::get;
  }

  public void incrementRemoteUnknownProcesses() {
    remoteUnknownProcesses.incrementAndGet();
  }

  public void decrementRemoteUnknownProcesses() {
    decrementNonNegative(remoteUnknownProcesses);
  }

  public long getRemoteUnknownProcesses() {
    return Math.max(0L, remoteUnknownProcessesSupplier.getAsLong());
  }

  public void setLocalHandoffWaitTables(long count) {
    requireNonNegative(count, "count");
    localHandoffWaitTables.set(count);
    localHandoffWaitTablesSupplier = localHandoffWaitTables::get;
  }

  public void incrementLocalHandoffWaitTables() {
    localHandoffWaitTables.incrementAndGet();
  }

  public void decrementLocalHandoffWaitTables() {
    decrementNonNegative(localHandoffWaitTables);
  }

  public long getLocalHandoffWaitTables() {
    return Math.max(0L, localHandoffWaitTablesSupplier.getAsLong());
  }

  public void setLocalMaintenanceQueueDepth(long depth) {
    requireNonNegative(depth, "depth");
    localMaintenanceQueueDepth.set(depth);
    localMaintenanceQueueDepthSupplier = localMaintenanceQueueDepth::get;
  }

  public long getLocalMaintenanceQueueDepth() {
    return Math.max(0L, localMaintenanceQueueDepthSupplier.getAsLong());
  }

  public void recordLocalMaintenanceRejected() {
    localMaintenanceRejectedTotal.inc();
  }

  public void recordLocalMaintenanceRejected(long count) {
    incrementCounter(localMaintenanceRejectedTotal, count);
  }

  public long getLocalMaintenanceRejectedTotal() {
    return localMaintenanceRejectedTotal.getCount();
  }

  public void recordMaintenanceStarvationPromotion() {
    maintenanceStarvationPromotionsTotal.inc();
  }

  public void recordMaintenanceStarvationPromotions(long count) {
    incrementCounter(maintenanceStarvationPromotionsTotal, count);
  }

  public long getMaintenanceStarvationPromotionsTotal() {
    return maintenanceStarvationPromotionsTotal.getCount();
  }

  private void registerMetricsInto(MetricRegistry targetRegistry) {
    Map<MetricKey, Metric> newlyRegistered = new LinkedHashMap<>();
    synchronized (targetRegistry) {
      try {
        for (MetricDefine define : ALL_DEFINITIONS) {
          MetricKey key = new MetricKey(define, Collections.emptyMap());
          if (targetRegistry.getMetrics().containsKey(key)) {
            targetRegistry.unregister(key);
          }
          Metric metric = metricForDefinition(define);
          MetricKey registeredKey = targetRegistry.register(define, Collections.emptyMap(), metric);
          newlyRegistered.put(registeredKey, metric);
        }
        registeredMetrics.clear();
        registeredMetrics.putAll(newlyRegistered);
        activeRegistry = targetRegistry;
        lastRegistry = targetRegistry;
      } catch (RuntimeException failure) {
        Map<MetricKey, Metric> current = targetRegistry.getMetrics();
        for (Map.Entry<MetricKey, Metric> entry : newlyRegistered.entrySet()) {
          if (current.get(entry.getKey()) == entry.getValue()) {
            targetRegistry.unregister(entry.getKey());
          }
        }
        registeredMetrics.clear();
        activeRegistry = null;
        throw failure;
      }
    }
  }

  private Metric metricForDefinition(MetricDefine define) {
    if (define == AMS_LIFECYCLE_REMOTE_UNKNOWN_PROCESSES) {
      return (Gauge<Long>) this::getRemoteUnknownProcesses;
    }
    if (define == AMS_LIFECYCLE_LOCAL_HANDOFF_WAIT_TABLES) {
      return (Gauge<Long>) this::getLocalHandoffWaitTables;
    }
    if (define == AMS_LIFECYCLE_LOCAL_MAINTENANCE_QUEUE_DEPTH) {
      return (Gauge<Long>) this::getLocalMaintenanceQueueDepth;
    }
    if (define == AMS_LIFECYCLE_LOCAL_MAINTENANCE_REJECTED_TOTAL) {
      return localMaintenanceRejectedTotal;
    }
    if (define == AMS_LIFECYCLE_MAINTENANCE_STARVATION_PROMOTIONS_TOTAL) {
      return maintenanceStarvationPromotionsTotal;
    }
    throw new IllegalArgumentException("Unsupported lifecycle metric definition: " + define);
  }

  private void resetTransientGauges() {
    remoteUnknownProcesses.set(0L);
    localHandoffWaitTables.set(0L);
    localMaintenanceQueueDepth.set(0L);
  }

  private static void decrementNonNegative(AtomicLong counter) {
    counter.updateAndGet(v -> v > 0L ? v - 1L : 0L);
  }

  private static void incrementCounter(Counter counter, long count) {
    requireNonNegative(count, "count");
    if (count > 0L) {
      counter.inc(count);
    }
  }

  private static void requireNonNegative(long value, String name) {
    if (value < 0L) {
      throw new IllegalArgumentException(name + " must be non-negative, got: " + value);
    }
  }
}
