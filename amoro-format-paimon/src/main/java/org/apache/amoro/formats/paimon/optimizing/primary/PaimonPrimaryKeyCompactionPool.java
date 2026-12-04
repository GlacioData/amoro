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

package org.apache.amoro.formats.paimon.optimizing.primary;

import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Shared worker pool for complete PK compaction attempts, including writer cleanup. */
final class PaimonPrimaryKeyCompactionPool {
  static final String THREAD_PREFIX = "paimon-pk-compaction-";

  // Limit simultaneous writers (and their lookup/spill state) in one Optimizer JVM. Keeping no
  // queued work gives the caller interruptible backpressure while all pool threads are busy.
  static final PaimonPrimaryKeyCompactionPool SHARED =
      new PaimonPrimaryKeyCompactionPool(
          Math.max(2, Math.min(32, Runtime.getRuntime().availableProcessors())));

  private final SynchronousQueue<Runnable> handoff = new SynchronousQueue<>(true);
  private final ThreadPoolExecutor pool;

  PaimonPrimaryKeyCompactionPool(int parallelism) {
    AtomicInteger threadIds = new AtomicInteger();
    pool =
        new ThreadPoolExecutor(
            0,
            parallelism,
            30L,
            TimeUnit.SECONDS,
            handoff,
            worker -> {
              Thread thread = new Thread(worker, THREAD_PREFIX + threadIds.incrementAndGet());
              thread.setDaemon(true);
              thread.setContextClassLoader(ClassLoader.getSystemClassLoader());
              return thread;
            });
  }

  boolean submit(FutureTask<?> attempt) throws InterruptedException {
    while (!attempt.isCancelled()) {
      if (Thread.interrupted()) {
        throw new InterruptedException("Interrupted while waiting for a Paimon compaction worker.");
      }
      try {
        pool.execute(attempt);
        return true;
      } catch (RejectedExecutionException busy) {
        // Periodically retry so an explicit close is observed even if no worker can take
        // the handoff, and so a just-expired idle worker is replaced by pool.execute().
        if (handoff.offer(attempt, 100L, TimeUnit.MILLISECONDS)) {
          return true;
        }
      }
    }
    return false;
  }
}
