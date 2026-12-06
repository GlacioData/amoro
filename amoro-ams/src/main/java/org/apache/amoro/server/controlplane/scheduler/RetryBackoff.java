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

package org.apache.amoro.server.controlplane.scheduler;

import java.util.concurrent.TimeUnit;

/** Saturating Fibonacci retry delays shared by mailbox and external probes. */
final class RetryBackoff {
  static final long MAX_DELAY_NANOS = Long.MAX_VALUE / 4;
  static final long MAX_JITTER_NANOS = TimeUnit.MILLISECONDS.toNanos(250);
  static final RetryBackoff DEFAULT =
      new RetryBackoff(new long[] {3, 3, 5, 8, 13, 21, 34, 55}, TimeUnit.SECONDS);

  private final long[] nanos;

  RetryBackoff(long[] delays, TimeUnit unit) {
    if (delays.length == 0 || delays.length > Short.MAX_VALUE) {
      throw new IllegalArgumentException("Invalid retry backoff length");
    }
    nanos = new long[delays.length];
    for (int i = 0; i < delays.length; i++) {
      long delay = unit.toNanos(delays[i]);
      if (delay <= 0 || delay > MAX_DELAY_NANOS - MAX_JITTER_NANOS) {
        throw new IllegalArgumentException("Invalid retry backoff delay");
      }
      nanos[i] = delay;
    }
  }

  long delay(int step) {
    return nanos[Math.min(step, nanos.length - 1)];
  }

  short advance(short step) {
    return (short) Math.min(step + 1, nanos.length);
  }
}
