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

package org.apache.amoro.process;

import org.apache.amoro.config.ConfigOption;
import org.apache.amoro.config.ConfigOptions;
import org.apache.amoro.config.Configurations;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * Local execution engine that runs {@link org.apache.amoro.process.LocalProcess} instances in AMS
 * thread pools.
 *
 * <p>The engine maintains multiple thread pools keyed by {@link
 * org.apache.amoro.process.LocalProcess#tag()}.
 */
public class LocalExecutionEngine implements ExecuteEngine {
  private static final Logger LOG = LoggerFactory.getLogger(LocalExecutionEngine.class);

  public static final String ENGINE_NAME = "local";
  public static final String DEFAULT_POOL = "default";
  public static final String POOL_CONFIG_PREFIX = "pool.";
  public static final String POOL_SIZE_SUFFIX = ".thread-count";
  public static final String POOL_QUEUE_CAPACITY_SUFFIX = ".queue-capacity";
  public static final String TABLE_META_SYNC_POOL = "table-meta-sync";
  public static final ConfigOption<Integer> DEFAULT_POOL_SIZE =
      ConfigOptions.key(POOL_CONFIG_PREFIX + DEFAULT_POOL + POOL_SIZE_SUFFIX)
          .intType()
          .defaultValue(10);
  /** Waiting tasks per pool. Override a named pool with {@code pool.<name>.queue-capacity}. */
  public static final ConfigOption<Integer> DEFAULT_QUEUE_CAPACITY =
      ConfigOptions.key(POOL_CONFIG_PREFIX + DEFAULT_POOL + POOL_QUEUE_CAPACITY_SUFFIX)
          .intType()
          .defaultValue(256);

  public static final ConfigOption<Duration> PROCESS_STATUS_TTL =
      ConfigOptions.key("process.status.ttl").durationType().defaultValue(Duration.ofHours(4));

  private final Object lifecycleLock = new Object();
  private volatile Map<String, ThreadPoolExecutor> pools = Collections.emptyMap();
  private final ConcurrentHashMap<String, ProcessHolder> processes = new ConcurrentHashMap<>();

  private volatile long statusTtl = PROCESS_STATUS_TTL.defaultValue().toMillis();

  @Override
  public EngineType engineType() {
    return EngineType.of(ENGINE_NAME);
  }

  @Override
  public ProcessStatus getStatus(String processIdentifier) {
    return getStatusInfo(processIdentifier).getStatus();
  }

  @Override
  public ProcessStatusInfo getStatusInfo(String processIdentifier) {
    if (processIdentifier == null || processIdentifier.isEmpty()) {
      return ProcessStatusInfo.of(ProcessStatus.UNKNOWN);
    }
    expire();

    ProcessHolder process = processes.get(processIdentifier);
    if (process == null) {
      return ProcessStatusInfo.of(ProcessStatus.UNKNOWN);
    }
    return ProcessStatusInfo.of(process.getStatus(), process.failedInfo());
  }

  @Override
  public String submitTableProcess(TableProcess tableProcess) {
    if (!(tableProcess instanceof LocalProcess)) {
      throw new RemoteSubmitRejectedBeforeDispatchException(
          "LocalExecutionEngine requires a LocalProcess");
    }

    LocalProcess localProcess = (LocalProcess) tableProcess;
    String tag = localProcess.tag();
    ThreadPoolExecutor executor = getPool(tag);
    if (executor == null || executor.isShutdown()) {
      throw new RemoteSubmitRejectedBeforeDispatchException("Local pool is unavailable for " + tag);
    }

    String identifier = UUID.randomUUID().toString();
    ProcessHolder holder = new ProcessHolder(executor, localProcess::run);
    try {
      // AbortPolicy rejects synchronously even if close() races with admission.
      executor.execute(holder.futureTask());
    } catch (RejectedExecutionException e) {
      throw new RemoteSubmitRejectedBeforeDispatchException(
          "Local pool rejected submission for " + tag, e);
    }
    processes.put(identifier, holder);
    expire();
    return identifier;
  }

  @Override
  public ProcessStatus tryCancelTableProcess(TableProcess tableProcess, String processIdentifier) {
    if (processIdentifier == null || processIdentifier.isEmpty()) {
      return ProcessStatus.UNKNOWN;
    }
    ProcessHolder p = this.processes.get(processIdentifier);
    if (p == null) {
      return ProcessStatus.UNKNOWN;
    }
    if (p.finishTime() > 0) {
      return p.getStatus();
    }
    p.cancel();
    return p.getStatus();
  }

  @Override
  public void open(Map<String, String> properties) {
    Map<String, String> effectiveProperties =
        properties == null ? Collections.emptyMap() : properties;
    Configurations configs = Configurations.fromMap(effectiveProperties);
    int defaultSize = configs.getInteger(DEFAULT_POOL_SIZE);
    int defaultCapacity = configs.getInteger(DEFAULT_QUEUE_CAPACITY);
    Map<String, ThreadPoolExecutor> configuredPools = new HashMap<>();
    try {
      configuredPools.put(DEFAULT_POOL, newFixedPool(DEFAULT_POOL, defaultSize, defaultCapacity));

      Set<String> customPools =
          effectiveProperties.keySet().stream()
              .filter(key -> key.startsWith(POOL_CONFIG_PREFIX))
              .map(key -> key.substring(POOL_CONFIG_PREFIX.length()))
              .map(key -> key.substring(0, key.indexOf(".")))
              .map(String::toLowerCase)
              .filter(name -> !DEFAULT_POOL.equalsIgnoreCase(name))
              .collect(Collectors.toSet());

      customPools.forEach(
          name -> {
            ConfigOption<Integer> poolSizeOpt =
                ConfigOptions.key(POOL_CONFIG_PREFIX + name + POOL_SIZE_SUFFIX)
                    .intType()
                    .defaultValue(-1);
            int size = configs.getInteger(poolSizeOpt);
            Preconditions.checkArgument(
                size > 0, "Pool thread-count is not configured for %s", name);
            ConfigOption<Integer> capacityOpt =
                ConfigOptions.key(POOL_CONFIG_PREFIX + name + POOL_QUEUE_CAPACITY_SUFFIX)
                    .intType()
                    .defaultValue(defaultCapacity);
            int capacity = configs.getInteger(capacityOpt);
            configuredPools.put(name, newFixedPool(name, size, capacity));
            LOG.info(
                "Initialize local pool {} with {} threads and queue capacity {}",
                name,
                size,
                capacity);
          });
    } catch (RuntimeException e) {
      configuredPools.values().forEach(ThreadPoolExecutor::shutdown);
      throw e;
    }
    long newStatusTtl = configs.getDurationInMillis(PROCESS_STATUS_TTL);
    Map<String, ThreadPoolExecutor> previousPools;
    synchronized (lifecycleLock) {
      previousPools = this.pools;
      this.statusTtl = newStatusTtl;
      this.pools = Collections.unmodifiableMap(configuredPools);
    }
    previousPools.values().forEach(ThreadPoolExecutor::shutdown);
  }

  @Override
  public void close() {
    Map<String, ThreadPoolExecutor> previousPools;
    synchronized (lifecycleLock) {
      previousPools = this.pools;
      this.pools = Collections.emptyMap();
    }
    previousPools.values().forEach(ThreadPoolExecutor::shutdown);
  }

  @Override
  public String name() {
    return ENGINE_NAME;
  }

  private ThreadPoolExecutor getPool(String tag) {
    Map<String, ThreadPoolExecutor> currentPools = this.pools;
    ThreadPoolExecutor pool = tag == null ? null : currentPools.get(tag);
    return pool != null ? pool : currentPools.get(DEFAULT_POOL);
  }

  private ThreadPoolExecutor newFixedPool(String tag, int size, int queueCapacity) {
    Preconditions.checkArgument(
        queueCapacity > 0, "Pool queue-capacity must be positive for %s", tag);
    return new ThreadPoolExecutor(
        size,
        size,
        60,
        TimeUnit.SECONDS,
        new LinkedBlockingQueue<>(queueCapacity),
        new ThreadFactoryBuilder().setDaemon(false).setNameFormat("local-" + tag + "-%d").build(),
        new ThreadPoolExecutor.AbortPolicy());
  }

  private void expire() {
    long threshold = System.currentTimeMillis() - statusTtl;
    Set<String> expireIdentifiers =
        processes.entrySet().stream()
            .filter(e -> e.getValue().finishTime() > 0 && e.getValue().finishTime() < threshold)
            .map(Map.Entry::getKey)
            .collect(Collectors.toSet());
    expireIdentifiers.forEach(processes::remove);
  }

  private static class ProcessHolder {
    private final ThreadPoolExecutor executor;
    private final FutureTask<Void> futureTask;
    private final AtomicLong finishTime = new AtomicLong(-1);
    private final AtomicReference<ProcessStatus> status =
        new AtomicReference<>(ProcessStatus.RUNNING);
    private final AtomicReference<String> failedInfo = new AtomicReference<>("");

    public ProcessHolder(ThreadPoolExecutor executor, Runnable task) {
      this.executor = executor;
      this.futureTask =
          new FutureTask<Void>(
              () -> {
                try {
                  task.run();
                  onComplete(null);
                } catch (Throwable t) {
                  onComplete(t);
                }
              },
              null) {
            @Override
            protected void done() {
              if (isCancelled()) {
                onCancelled();
              }
            }
          };
    }

    public FutureTask<Void> futureTask() {
      return futureTask;
    }

    private void onComplete(Throwable e) {
      finishTime.compareAndSet(-1, System.currentTimeMillis());
      if (e != null) {
        status.compareAndSet(ProcessStatus.RUNNING, ProcessStatus.FAILED);
        failedInfo.compareAndSet("", exceptionToString(e));
      } else {
        status.compareAndSet(ProcessStatus.RUNNING, ProcessStatus.SUCCESS);
      }
    }

    private void onCancelled() {
      finishTime.compareAndSet(-1, System.currentTimeMillis());
      status.compareAndSet(ProcessStatus.RUNNING, ProcessStatus.CANCELED);
    }

    private static String exceptionToString(Throwable throwable) {
      StringWriter sw = new StringWriter();
      throwable.printStackTrace(new PrintWriter(sw));
      return sw.toString();
    }

    public ProcessStatus getStatus() {
      return status.get();
    }

    public void cancel() {
      if (finishTime() > 0) {
        return;
      }
      status.compareAndSet(ProcessStatus.RUNNING, ProcessStatus.CANCELED);
      futureTask.cancel(true);
      executor.remove(futureTask);
    }

    public long finishTime() {
      return this.finishTime.get();
    }

    public String failedInfo() {
      return failedInfo.get();
    }
  }
}
