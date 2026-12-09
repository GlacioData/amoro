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

package org.apache.amoro.formats.paimon.optimizing;

import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/** Classifies failures at the native publication boundary and in legacy exception chains. */
public final class PaimonCommitFailure {
  private static final String LOCK_FAILURE = "Acquire lock failed for table ";
  private static final String PREPARE_FAILURE = "Exception occurs when preparing snapshot #";

  private PaimonCommitFailure() {}

  public static OptimizingCommitException classify(
      CommitMode mode, String message, Throwable cause, boolean definitelyNotPublished) {
    return mode == CommitMode.NORMAL && definitelyNotPublished
        ? OptimizingCommitException.beforePublication(message, cause)
        : unresolved(message, cause);
  }

  public static OptimizingCommitException unresolved(String message, Throwable cause) {
    return new PublicationUnresolved(message, cause);
  }

  public static boolean isUnresolved(Throwable failure) {
    return failure instanceof PublicationUnresolved;
  }

  public static boolean isPreWriteLockFailure(Throwable failure) {
    // Hive acquires the lock before invoking the filesystem snapshot write.
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-hive/paimon-hive-catalog/src/main/java/org/apache/paimon/hive/HiveCatalogLock.java#L68-L74
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-hive/paimon-hive-catalog/src/main/java/org/apache/paimon/hive/HiveCatalogLock.java#L114-L137
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/catalog/RenamingSnapshotCommit.java#L50-L73
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = failure; cause != null && visited.add(cause); cause = cause.getCause()) {
      if (hasPrefix(cause, LOCK_FAILURE)) {
        return true;
      }
    }
    return false;
  }

  public static boolean provesPrePublication(Throwable failure) {
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable cause = failure.getCause();
        cause != null && visited.add(cause);
        cause = cause.getCause()) {
      if (isPrePublicationRejection(cause)) {
        return !hasAmbiguousCause(failure);
      }
    }
    return false;
  }

  public static boolean hasAmbiguousCause(Throwable failure) {
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    ArrayDeque<Throwable> remaining = new ArrayDeque<>();
    remaining.add(failure);
    while (!remaining.isEmpty()) {
      Throwable cause = remaining.removeFirst();
      if (!visited.add(cause)) {
        continue;
      }
      if (cause instanceof PublicationUnresolved
          || cause instanceof IOException
          || cause instanceof UncheckedIOException
          || "CommitStateUnknownException".equals(cause.getClass().getSimpleName())
          || isThriftException(cause)) {
        return true;
      }
      // I/O beneath Paimon's manifest preparation wrapper precedes the snapshot write.
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java#L992-L1017
      if (cause.getCause() != null && !isPrePublicationRejection(cause)) {
        remaining.add(cause.getCause());
      }
      Collections.addAll(remaining, cause.getSuppressed());
    }
    return false;
  }

  private static boolean isPrePublicationRejection(Throwable cause) {
    return cause instanceof PrePublicationRejection
        || hasPrefix(cause, PREPARE_FAILURE)
        || hasPrefix(cause, LOCK_FAILURE);
  }

  private static boolean hasPrefix(Throwable failure, String prefix) {
    return failure instanceof RuntimeException
        && failure.getMessage() != null
        && failure.getMessage().startsWith(prefix);
  }

  private static boolean isThriftException(Throwable cause) {
    for (Class<?> type = cause.getClass(); type != null; type = type.getSuperclass()) {
      if ("TException".equals(type.getSimpleName())) {
        return true;
      }
    }
    return false;
  }

  /** Marks a local rejection raised before the native snapshot write. */
  public interface PrePublicationRejection {}

  // A later deterministic error cannot resolve an earlier uncertain write or a replay.
  private static final class PublicationUnresolved extends OptimizingCommitException {
    private static final long serialVersionUID = 1L;

    private PublicationUnresolved(String message, Throwable cause) {
      super(message, cause);
    }
  }
}
