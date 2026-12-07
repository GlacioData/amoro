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

package org.apache.amoro.controlplane.spi;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.exception.OptimizingCommitException;

/**
 * Read-only idempotent publication probe invoked during commit recovery to deterministically
 * resolve an uncertain {@link CommitReceipt.State#IN_FLIGHT} receipt against underlying lakehouse
 * metadata.
 *
 * <p><b>Safety contract:</b> Implementations MUST only return {@link ProbeOutcome#NOT_PUBLISHED}
 * when underlying metadata proves the commit attempt can never become published; transient metadata
 * invisibility, catalog lag, or storage I/O errors MUST return {@link ProbeOutcome#INDETERMINATE}.
 */
@FunctionalInterface
public interface CommitPublicationProbe {

  /** Singleton fallback probe used by formats or legacy factories without read-only probing. */
  CommitPublicationProbe UNSUPPORTED = (table, receipt) -> ProbeOutcome.INDETERMINATE;

  /** Result of inspecting lakehouse storage metadata for an in-flight commit token. */
  enum ProbeOutcome {
    /** Metadata proves the commit token was durably published to the table. */
    PUBLISHED,
    /**
     * Metadata proves the prior commit attempt can never publish (fenced/expired/superseded); safe
     * to seal the receipt and abort.
     */
    NOT_PUBLISHED,
    /**
     * Publication status is uncertain due to transient invisibility, catalog lag, or I/O failure;
     * caller must retain the {@code IN_FLIGHT} receipt and retry with backoff.
     */
    INDETERMINATE
  }

  /**
   * Inspects underlying table metadata (e.g., Iceberg snapshot summaries, Paimon commit
   * identifiers, or Lance manifest transaction UUIDs) without mutating table state.
   */
  ProbeOutcome probe(AmoroTable<?> table, CommitReceipt receipt);

  /** Classifies an exception returned by the format's synchronous commit call. */
  default boolean isDefinitelyNotPublished(Exception failure) {
    return failure instanceof OptimizingCommitException
        && ((OptimizingCommitException) failure).isDefinitelyNotPublished();
  }

  /** Returns the default probe returning {@link ProbeOutcome#INDETERMINATE}. */
  static CommitPublicationProbe unsupported() {
    return UNSUPPORTED;
  }
}
