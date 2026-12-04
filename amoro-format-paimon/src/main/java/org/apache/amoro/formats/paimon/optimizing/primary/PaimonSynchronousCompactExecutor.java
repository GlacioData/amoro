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

import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.ForwardingExecutorService;
import org.apache.amoro.shade.guava32.com.google.common.util.concurrent.MoreExecutors;

import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Runs Paimon compaction in its owning writer thread without creating another worker. */
final class PaimonSynchronousCompactExecutor extends ForwardingExecutorService
    implements AutoCloseable {
  private final ExecutorService direct = MoreExecutors.newDirectExecutorService();
  private Throwable firstFailure;

  @Override
  protected ExecutorService delegate() {
    return direct;
  }

  // Paimon 1.4.2 MergeTreeCompactManager submits its CompactTask through this overload.
  @Override
  public <T> Future<T> submit(Callable<T> callable) {
    FutureTask<T> task =
        new FutureTask<T>(callable) {
          private boolean failed;
          private boolean cancelledFailure;

          @Override
          protected void setException(Throwable failure) {
            failed = true;
            if (firstFailure == null) {
              firstFailure = failure;
            }
            super.setException(failure);
          }

          @Override
          public boolean cancel(boolean mayInterruptIfRunning) {
            if (failed && !cancelledFailure) {
              // MergeTreeWriter.close first cancels, then syncs. A failed FutureTask would
              // otherwise throw again during close and prevent the writer from deleting
              // uncommitted output. Successful futures remain readable during native cleanup.
              cancelledFailure = true;
              return true;
            }
            return super.cancel(mayInterruptIfRunning);
          }

          @Override
          public boolean isCancelled() {
            return cancelledFailure || super.isCancelled();
          }

          @Override
          public T get() throws ExecutionException, InterruptedException {
            checkCancelledFailure();
            return super.get();
          }

          @Override
          public T get(long timeout, TimeUnit unit)
              throws ExecutionException, InterruptedException, TimeoutException {
            checkCancelledFailure();
            return super.get(timeout, unit);
          }

          private void checkCancelledFailure() {
            if (cancelledFailure) {
              throw new CancellationException();
            }
          }
        };
    direct.execute(task);
    return task;
  }

  void rethrowIfFailed() throws ExecutionException {
    if (firstFailure != null) {
      throw new ExecutionException(firstFailure);
    }
  }

  @Override
  public void close() {
    direct.shutdown();
  }
}
