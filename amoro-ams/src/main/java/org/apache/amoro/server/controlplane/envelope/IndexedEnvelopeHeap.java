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

import java.util.Arrays;

/** Intrusive deadline heap. The scheduler must hold its heap lock for all mutations. */
public final class IndexedEnvelopeHeap {
  private TableControlEnvelope[] entries = new TableControlEnvelope[16];
  private volatile int size;

  public int size() {
    return size;
  }

  public TableControlEnvelope peek() {
    return entries[0];
  }

  public void add(TableControlEnvelope envelope, long deadline) {
    if (size == entries.length) {
      entries = Arrays.copyOf(entries, entries.length + (entries.length >>> 1));
    }
    envelope.setNextDesiredNanos(deadline);
    siftUp(size, envelope);
    size++;
  }

  public void expedite(TableControlEnvelope envelope, long deadline) {
    if (deadline - envelope.getNextDesiredNanos() < 0) {
      envelope.setNextDesiredNanos(deadline);
      siftUp(envelope.heapIndex, envelope);
    }
  }

  public void remove(TableControlEnvelope envelope) {
    int index = envelope.heapIndex;
    if (index < 0) {
      return;
    }
    int last = size - 1;
    TableControlEnvelope tail = entries[last];
    entries[last] = null;
    envelope.heapIndex = -1;
    if (index != last) {
      if (before(tail, envelope)) {
        siftUp(index, tail);
      } else {
        siftDown(index, tail, last);
      }
    }
    size = last;
  }

  public void clear() {
    for (int i = 0; i < size; i++) {
      entries[i].heapIndex = -1;
      entries[i] = null;
    }
    size = 0;
  }

  private void siftUp(int index, TableControlEnvelope envelope) {
    while (index > 0) {
      int parent = (index - 1) >>> 1;
      TableControlEnvelope parentEnvelope = entries[parent];
      if (!before(envelope, parentEnvelope)) {
        break;
      }
      place(index, parentEnvelope);
      index = parent;
    }
    place(index, envelope);
  }

  private void siftDown(int index, TableControlEnvelope envelope, int limit) {
    while (index < (limit >>> 1)) {
      int child = (index << 1) + 1;
      if (child + 1 < limit && before(entries[child + 1], entries[child])) {
        child++;
      }
      if (!before(entries[child], envelope)) {
        break;
      }
      place(index, entries[child]);
      index = child;
    }
    place(index, envelope);
  }

  private void place(int index, TableControlEnvelope envelope) {
    entries[index] = envelope;
    envelope.heapIndex = index;
  }

  private static boolean before(TableControlEnvelope left, TableControlEnvelope right) {
    // Compare elapsed nanos so System.nanoTime() can wrap through Long.MIN_VALUE.
    long difference = left.getNextDesiredNanos() - right.getNextDesiredNanos();
    return difference < 0 || (difference == 0 && left.getTableId() < right.getTableId());
  }
}
