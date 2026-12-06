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

package org.apache.amoro.formats.iceberg.controlplane;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;

import javax.annotation.Nullable;

import java.util.Map;

/**
 * Shared read-only commit publication inspection helpers for Iceberg and Mixed-Format snapshots.
 *
 * <p>All methods obey the {@link org.apache.amoro.controlplane.spi.CommitPublicationProbe} safety
 * contract: never mutate table state, never conclude {@code NOT_PUBLISHED} without authoritative
 * negative proof (which Iceberg/Mixed metadata cannot provide under snapshot rollback), and
 * validate {@code amoro.commit-token} verbatim without trimming whitespace or ignoring blank
 * tokens.
 */
final class IcebergSnapshotProbeSupport {

  static final String PROCESS_ID_SUMMARY_KEY = "amoro.process-id";
  static final String COMMIT_TOKEN_SUMMARY_KEY = "amoro.commit-token";

  private IcebergSnapshotProbeSupport() {}

  /**
   * Refreshes {@code icebergTable} and searches current + retained snapshots for an exact match to
   * {@code receipt}. Returns the matching {@link Snapshot}, or {@code null} if not found.
   */
  @Nullable
  static Snapshot findMatchingSnapshot(Table icebergTable, CommitReceipt receipt) {
    icebergTable.refresh();
    Snapshot current = icebergTable.currentSnapshot();
    if (snapshotMatchesReceipt(current, receipt)) {
      return current;
    }
    Iterable<Snapshot> snapshots = icebergTable.snapshots();
    if (snapshots != null) {
      for (Snapshot snapshot : snapshots) {
        if (snapshotMatchesReceipt(snapshot, receipt)) {
          return snapshot;
        }
      }
    }
    return null;
  }

  /**
   * Returns {@code true} when {@code snapshot} carries a valid {@code amoro.process-id} and/or
   * {@code amoro.commit-token} summary entry matching {@code receipt} verbatim, rejecting any
   * present blank or mismatched value without falling back to the sibling property.
   */
  static boolean snapshotMatchesReceipt(@Nullable Snapshot snapshot, CommitReceipt receipt) {
    if (snapshot == null || receipt == null || !receipt.isBound()) {
      return false;
    }
    Map<String, String> summary = snapshot.summary();
    if (summary == null || summary.isEmpty()) {
      return false;
    }
    boolean hasTokenKey = summary.containsKey(COMMIT_TOKEN_SUMMARY_KEY);
    if (hasTokenKey) {
      String summaryToken = summary.get(COMMIT_TOKEN_SUMMARY_KEY);
      if (summaryToken == null || !summaryToken.equals(receipt.getCommitToken())) {
        return false;
      }
    }
    boolean hasProcessIdKey = summary.containsKey(PROCESS_ID_SUMMARY_KEY);
    if (hasProcessIdKey) {
      String rawProcessId = summary.get(PROCESS_ID_SUMMARY_KEY);
      if (rawProcessId == null || !Long.toString(receipt.getProcessId()).equals(rawProcessId)) {
        return false;
      }
    }
    return hasTokenKey || hasProcessIdKey;
  }

  static TableVersionStamp safeCurrentStamp(AmoroTable<?> table) {
    TableVersionStamp stamp = TableVersionStamp.fromSnapshot(table.currentSnapshot());
    return stamp != null ? stamp : TableVersionStamp.empty();
  }

  static IcebergProbeResult concludeUnmatched(String tableLabel) {
    // Iceberg/Mixed metadata does not provide authoritative negative proof across rollbacks or
    // snapshot expiration, so absence must always remain INDETERMINATE.
    return IcebergProbeResult.indeterminate(
        "No matching commit snapshot observed on "
            + tableLabel
            + "; publication remains indeterminate");
  }
}
