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

package org.apache.amoro.formats.paimon;

import static org.apache.amoro.table.descriptor.SnapshotReadException.Reason.READ_FAILED;
import static org.apache.amoro.table.descriptor.SnapshotReadException.Reason.TIMEOUT;
import static org.apache.amoro.table.descriptor.SnapshotReadException.Reason.UNAVAILABLE;

import org.apache.amoro.table.descriptor.SnapshotReadException;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** Cooperative request budget. Blocking FileIO still needs finite client timeouts. */
public final class PaimonSnapshotReadDeadline {
  private final LongSupplier clock;
  private final long started;
  private final long budget;

  public PaimonSnapshotReadDeadline() {
    this(System::nanoTime, TimeUnit.SECONDS.toNanos(30));
  }

  PaimonSnapshotReadDeadline(LongSupplier clock, long budget) {
    this.clock = clock;
    this.started = clock.getAsLong();
    this.budget = budget;
  }

  public void check() {
    remainingNanos();
  }

  long remainingNanos() {
    if (Thread.currentThread().isInterrupted()) {
      throw interrupted(null);
    }
    long remaining = budget - (clock.getAsLong() - started);
    if (remaining <= 0) {
      throw timedOut(null);
    }
    return remaining;
  }

  RuntimeException classify(RuntimeException failure) {
    if (failure instanceof SnapshotReadException) {
      return failure;
    }
    if (Thread.currentThread().isInterrupted() || hasInterruptedCause(failure)) {
      return interrupted(failure);
    }
    if (clock.getAsLong() - started >= budget) {
      return timedOut(failure);
    }
    return failure;
  }

  static SnapshotReadException interrupted(Throwable cause) {
    return new SnapshotReadException(UNAVAILABLE, "Snapshot read interrupted", cause);
  }

  static SnapshotReadException timedOut(Throwable cause) {
    return new SnapshotReadException(TIMEOUT, "Snapshot read exceeded its request budget", cause);
  }

  private static boolean hasInterruptedCause(Throwable failure) {
    // SocketTimeoutException is an InterruptedIOException, independent of the caller's interrupt.
    // https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/net/SocketTimeoutException.html
    if (failure.getCause() == null) {
      return false;
    }
    Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = failure; cause != null && seen.add(cause); cause = cause.getCause()) {
      if (cause instanceof InterruptedException) {
        return true;
      }
    }
    return false;
  }

  <T> T call(Callable<T> action) {
    check();
    try {
      T value = action.call();
      check();
      return value;
    } catch (SnapshotReadException e) {
      throw e;
    } catch (Exception e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      check();
      throw new SnapshotReadException(READ_FAILED, "Failed to read snapshot metadata", e);
    }
  }
}
