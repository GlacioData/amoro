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

package org.apache.amoro.formats.paimon.controlplane;

import org.apache.amoro.AmoroTable;
import org.apache.amoro.controlplane.spi.CommitPublicationProbe;
import org.apache.amoro.controlplane.spi.CommitReceipt;
import org.apache.amoro.controlplane.spi.TableActionPlan;
import org.apache.amoro.controlplane.spi.TableVersionStamp;
import org.apache.amoro.exception.OptimizingCommitException;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.plan.PaimonOptimizingPlanner;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionInput;
import org.apache.amoro.optimizing.TableOptimizingCommitter.CommitMode;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.shade.guava32.com.google.common.base.Preconditions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.table.DataTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SnapshotManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Strictly read-only {@link CommitPublicationProbe} for Apache Paimon tables.
 *
 * <p>Scans retained snapshots backwards from {@code SnapshotManager.latestSnapshot()} checking the
 * exact {@code (commitUser, commitIdentifier, CommitKind.COMPACT)} identity produced by {@code
 * PaimonTableCommit} and {@code PaimonPrimaryKeyTableCommit}. Any read/catalog failure, snapshot
 * gap, bounded scan limit exhaustion, bare default {@code amoro-<processId>} token without
 * encoded/explicit {@code commitUser}, or absent match (including possible rollback) fails closed
 * with {@link ProbeOutcome#INDETERMINATE}.
 */
public final class PaimonCommitPublicationProbe implements CommitPublicationProbe {

  private static final Logger LOG = LoggerFactory.getLogger(PaimonCommitPublicationProbe.class);

  /** Default bounded backward snapshot scan limit aligned with Paimon committers. */
  public static final int DEFAULT_MAX_SNAPSHOT_PROBES = 256;

  /** Property key matching {@link PaimonOptimizingPlanner#COMMIT_USER_PROPERTY}. */
  public static final String COMMIT_USER_PROPERTY = PaimonOptimizingPlanner.COMMIT_USER_PROPERTY;

  /** Canonical prefix for composite Paimon tokens. */
  public static final String TOKEN_PREFIX = "paimon:";

  /**
   * Versioned length-prefixed token format {@code
   * paimon:v1:<commitUserLen>:<commitUser>:<commitIdentifier>} preserving exact {@code commitUser}
   * verbatim (including leading/trailing whitespace and colons).
   */
  public static final String TOKEN_V1_PREFIX = "paimon:v1:";

  private final int maxSnapshotProbes;

  /** Creates a publication probe with the default {@value #DEFAULT_MAX_SNAPSHOT_PROBES} budget. */
  public PaimonCommitPublicationProbe() {
    this(DEFAULT_MAX_SNAPSHOT_PROBES);
  }

  /** Creates a publication probe with an explicit positive snapshot scan bound. */
  public PaimonCommitPublicationProbe(int maxSnapshotProbes) {
    Preconditions.checkArgument(
        maxSnapshotProbes > 0, "maxSnapshotProbes must be > 0, got %s", maxSnapshotProbes);
    this.maxSnapshotProbes = maxSnapshotProbes;
  }

  /**
   * Losslessly encodes a Paimon {@code (commitUser, commitIdentifier)} pair into a {@link
   * CommitReceipt} token without trimming whitespace or colliding on colons.
   */
  public static String encodeCommitToken(String commitUser, long commitIdentifier) {
    Preconditions.checkArgument(
        commitUser != null && !commitUser.trim().isEmpty(), "commitUser must not be blank");
    Preconditions.checkArgument(
        commitIdentifier > 0L, "commitIdentifier must be > 0, got %s", commitIdentifier);
    return TOKEN_V1_PREFIX + commitUser.length() + ":" + commitUser + ":" + commitIdentifier;
  }

  /** Alias for {@link #encodeCommitToken(String, long)} retained for readability. */
  public static String formatCommitToken(String commitUser, long commitIdentifier) {
    return encodeCommitToken(commitUser, commitIdentifier);
  }

  /**
   * Inspects planned Paimon tasks in {@code plan} ({@link PaimonCompactionInput} and {@link
   * PaimonPrimaryKeyCompactionInput}) and extracts a lossless encoded commit token binding the
   * exact planner-generated {@code commitUser} and {@code commitIdentifier}. Returns empty if
   * {@code plan} is null, not ready, carries non-Paimon tasks, or carries inconsistent/invalid
   * identities.
   */
  public static Optional<String> extractCommitToken(@Nullable TableActionPlan plan) {
    if (plan == null || !plan.isReady() || plan.getTasks().isEmpty()) {
      return Optional.empty();
    }
    return extractTaskCommitToken(plan.getTasks());
  }

  static Optional<String> extractTaskCommitToken(List<StagedTaskDescriptor<?, ?, ?>> tasks) {
    String resolvedUser = null;
    long resolvedId = -1L;
    for (StagedTaskDescriptor<?, ?, ?> task : tasks) {
      if (task == null || task.getInput() == null) {
        return Optional.empty();
      }
      String taskUser;
      long taskId;
      Object input = task.getInput();
      if (input instanceof PaimonCompactionInput) {
        PaimonCompactionInput appendInput = (PaimonCompactionInput) input;
        taskUser = appendInput.getCommitUser();
        taskId = appendInput.getCommitIdentifier();
      } else if (input instanceof PaimonPrimaryKeyCompactionInput) {
        PaimonPrimaryKeyCompactionInput pkInput = (PaimonPrimaryKeyCompactionInput) input;
        taskUser = pkInput.getCommitUser();
        taskId = pkInput.getCommitIdentifier();
      } else {
        return Optional.empty();
      }
      if (taskUser == null || taskUser.trim().isEmpty() || taskId <= 0L) {
        return Optional.empty();
      }
      if (resolvedUser == null) {
        resolvedUser = taskUser;
        resolvedId = taskId;
      } else if (!resolvedUser.equals(taskUser) || resolvedId != taskId) {
        return Optional.empty();
      }
    }
    return resolvedUser == null
        ? Optional.empty()
        : Optional.of(encodeCommitToken(resolvedUser, resolvedId));
  }

  /** Tags a local preflight rejection while preserving uncertain failures and legacy replay. */
  public static OptimizingCommitException rejectBeforeCommit(CommitMode mode, Exception failure) {
    if (mode == CommitMode.NORMAL && !hasAmbiguousCause(failure)) {
      return OptimizingCommitException.beforePublication(failure.getMessage(), failure);
    }
    return failure instanceof OptimizingCommitException
        ? (OptimizingCommitException) failure
        : new OptimizingCommitException(failure.getMessage(), failure);
  }

  private static boolean hasAmbiguousCause(Throwable failure) {
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    ArrayDeque<Throwable> remaining = new ArrayDeque<>();
    remaining.add(failure);
    while (!remaining.isEmpty()) {
      Throwable cause = remaining.removeFirst();
      if (!visited.add(cause)) {
        continue;
      }
      if (cause instanceof IOException
          || cause instanceof UncheckedIOException
          || "CommitStateUnknownException".equals(cause.getClass().getSimpleName())) {
        return true;
      }
      if (cause.getCause() != null) {
        remaining.add(cause.getCause());
      }
      Collections.addAll(remaining, cause.getSuppressed());
    }
    return false;
  }

  /** Resolved Paimon snapshot commit identity pair derived from a fenced {@link CommitReceipt}. */
  public static final class PaimonCommitIdentity {
    private final String commitUser;
    private final long commitIdentifier;

    private PaimonCommitIdentity(String commitUser, long commitIdentifier) {
      this.commitUser = commitUser;
      this.commitIdentifier = commitIdentifier;
    }

    public String getCommitUser() {
      return commitUser;
    }

    public long getCommitIdentifier() {
      return commitIdentifier;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (!(o instanceof PaimonCommitIdentity)) {
        return false;
      }
      PaimonCommitIdentity that = (PaimonCommitIdentity) o;
      return commitIdentifier == that.commitIdentifier && commitUser.equals(that.commitUser);
    }

    @Override
    public int hashCode() {
      return Objects.hash(commitUser, commitIdentifier);
    }
  }

  /**
   * Derives the expected {@link PaimonCommitIdentity} verbatim from {@code receipt}, optional
   * {@code commitUserOverride}, and optional receipt properties ({@value #COMMIT_USER_PROPERTY}).
   *
   * <p>Fails closed (returns {@code null}) on unbound receipts, bare default {@code
   * amoro-<processId>} tokens without an explicit {@code commitUser}, malformed {@code paimon:*}
   * tokens, or conflicting identity metadata.
   */
  @Nullable
  public static PaimonCommitIdentity resolveCommitIdentity(
      @Nullable CommitReceipt receipt,
      @Nullable String commitUserOverride,
      @Nullable Map<String, String> properties) {
    if (receipt == null || !receipt.isBound()) {
      return null;
    }
    long expectedProcessId = receipt.getProcessId();
    String rawToken = nonBlankOrNull(receipt.getCommitToken());
    if (rawToken == null) {
      return null;
    }
    String explicitUser =
        firstNonNull(
            nonBlankOrNull(commitUserOverride),
            properties == null ? null : nonBlankOrNull(properties.get(COMMIT_USER_PROPERTY)));

    if (rawToken.startsWith(TOKEN_V1_PREFIX)) {
      PaimonCommitIdentity decoded = decodeV1Token(rawToken);
      if (decoded == null) {
        return null;
      }
      if (explicitUser != null && !explicitUser.equals(decoded.getCommitUser())) {
        return null;
      }
      return decoded;
    }
    if (rawToken.startsWith(TOKEN_PREFIX)) {
      return decodeLegacyCompositeToken(rawToken, expectedProcessId, explicitUser);
    }
    if (rawToken.equals(CommitReceipt.defaultCommitToken(expectedProcessId))) {
      // Bare amoro-<processId> never encodes Paimon's UUID-suffixed commitUser; require explicit
      // commitUser or fail closed as INDETERMINATE.
      return explicitUser != null
          ? new PaimonCommitIdentity(explicitUser, expectedProcessId)
          : null;
    }
    if (explicitUser != null && !explicitUser.equals(rawToken)) {
      return null;
    }
    return new PaimonCommitIdentity(rawToken, expectedProcessId);
  }

  @Nullable
  private static PaimonCommitIdentity decodeV1Token(String rawToken) {
    int lenStart = TOKEN_V1_PREFIX.length();
    int lenEnd = rawToken.indexOf(':', lenStart);
    if (lenEnd <= lenStart) {
      return null;
    }
    int userLen;
    try {
      String lenDigits = rawToken.substring(lenStart, lenEnd);
      if (!isAsciiDigits(lenDigits)) {
        return null;
      }
      userLen = Integer.parseInt(lenDigits);
    } catch (NumberFormatException ignored) {
      return null;
    }
    if (userLen <= 0) {
      return null;
    }
    int userStart = lenEnd + 1;
    // Require exact user length followed by ':' and at least 1 digit of positive commitIdentifier.
    if (rawToken.length() < userStart + userLen + 2) {
      return null;
    }
    int idSeparator = userStart + userLen;
    if (rawToken.charAt(idSeparator) != ':') {
      return null;
    }
    String commitUser = rawToken.substring(userStart, idSeparator);
    if (commitUser.trim().isEmpty()) {
      return null;
    }
    Long commitId = tryParsePositiveLongExact(rawToken.substring(idSeparator + 1));
    if (commitId == null) {
      return null;
    }
    return new PaimonCommitIdentity(commitUser, commitId.longValue());
  }

  @Nullable
  private static PaimonCommitIdentity decodeLegacyCompositeToken(
      String rawToken, long expectedProcessId, @Nullable String explicitUser) {
    String body = rawToken.substring(TOKEN_PREFIX.length());
    int lastColon = body.lastIndexOf(':');
    if (lastColon <= 0 || lastColon >= body.length() - 1) {
      return null;
    }
    Long suffixId = tryParsePositiveLongExact(body.substring(lastColon + 1));
    if (suffixId == null || suffixId.longValue() != expectedProcessId) {
      return null;
    }
    String parsedUser = body.substring(0, lastColon);
    if (parsedUser.trim().isEmpty()) {
      return null;
    }
    if (explicitUser != null && !explicitUser.equals(parsedUser)) {
      return null;
    }
    return new PaimonCommitIdentity(parsedUser, suffixId.longValue());
  }

  @Override
  public ProbeOutcome probe(AmoroTable<?> table, CommitReceipt receipt) {
    return inspect(table, receipt, null, null, null, false).getOutcome();
  }

  /** Probes with an explicit Paimon {@code commitUser} override when token uses default format. */
  public ProbeOutcome probe(
      AmoroTable<?> table, CommitReceipt receipt, @Nullable String commitUserOverride) {
    return inspect(table, receipt, commitUserOverride, null, null, false).getOutcome();
  }

  /** Probes with optional {@code commitUser} override and property map. */
  public ProbeOutcome probe(
      AmoroTable<?> table,
      CommitReceipt receipt,
      @Nullable String commitUserOverride,
      @Nullable Map<String, String> properties) {
    return inspect(table, receipt, commitUserOverride, properties, null, false).getOutcome();
  }

  /**
   * Fail-closed recovery probe accepting fencing hints ({@code expectedBaseVersion}, {@code
   * processSealed}). Because Paimon snapshots can be rolled back to an earlier snapshot ID/version,
   * absence of a matching {@code COMPACT} snapshot always returns {@link
   * ProbeOutcome#INDETERMINATE} rather than risking false {@code NOT_PUBLISHED}.
   */
  public ProbeOutcome probe(
      AmoroTable<?> table,
      CommitReceipt receipt,
      @Nullable TableVersionStamp expectedBaseVersion,
      boolean processSealed) {
    return inspect(table, receipt, null, null, expectedBaseVersion, processSealed).getOutcome();
  }

  /** Detailed inspection returning {@link PaimonProbeResult} with stamp and diagnostic detail. */
  public PaimonProbeResult inspect(AmoroTable<?> table, CommitReceipt receipt) {
    return inspect(table, receipt, null, null, null, false);
  }

  /**
   * Detailed inspection variant accepting explicit commitUser, properties, and fencing hints
   * (failing closed with {@link ProbeOutcome#INDETERMINATE} when no matching snapshot is observed).
   */
  public PaimonProbeResult inspect(
      AmoroTable<?> table,
      CommitReceipt receipt,
      @Nullable String commitUserOverride,
      @Nullable Map<String, String> properties,
      @Nullable TableVersionStamp expectedBaseVersion,
      boolean processSealed) {
    PaimonCommitIdentity identity = resolveCommitIdentity(receipt, commitUserOverride, properties);
    if (table == null || identity == null) {
      return PaimonProbeResult.indeterminate(
          "Paimon publication probe requires non-null table and valid commit identity");
    }
    SnapshotManager snapshotManager = resolveSnapshotManager(table);
    if (snapshotManager == null) {
      return PaimonProbeResult.indeterminate(
          "Table " + table.id() + " does not expose a Paimon SnapshotManager");
    }
    try {
      return runAuthenticated(table, () -> inspectSnapshots(table, snapshotManager, identity));
    } catch (Exception e) {
      LOG.warn(
          "Paimon publication probe failed transiently for table={} commitUser={} commitId={}",
          table.id(),
          identity.getCommitUser(),
          identity.getCommitIdentifier(),
          e);
      return PaimonProbeResult.indeterminate(
          "Failed to inspect Paimon snapshots for table " + table.id() + ": " + e.getMessage());
    }
  }

  private PaimonProbeResult inspectSnapshots(
      AmoroTable<?> table, SnapshotManager snapshotManager, PaimonCommitIdentity identity)
      throws Exception {
    Snapshot latest = snapshotManager.latestSnapshot();
    if (latest == null) {
      return PaimonProbeResult.indeterminate(
          "Latest Paimon snapshot is unavailable for table " + table.id());
    }
    Long earliestId = snapshotManager.earliestSnapshotId();
    long floorId =
        earliestId == null
            ? Snapshot.FIRST_SNAPSHOT_ID
            : Math.max(Snapshot.FIRST_SNAPSHOT_ID, earliestId.longValue());

    int remaining = maxSnapshotProbes;
    boolean interrupted = false;
    for (long id = latest.id(); id >= floorId; id--) {
      if (remaining-- <= 0) {
        interrupted = true;
        break;
      }
      Snapshot candidate = id == latest.id() ? latest : snapshotManager.tryGetSnapshot(id);
      if (candidate == null) {
        interrupted = true;
        break;
      }
      if (matchesCompactCommit(candidate, identity)) {
        TableVersionStamp matchedStamp =
            TableVersionStamp.singleDomain(candidate.id(), Math.max(0L, candidate.timeMillis()));
        return PaimonProbeResult.published(
            matchedStamp,
            "Found matching Paimon COMPACT commit at snapshot "
                + candidate.id()
                + " for commitUser="
                + identity.getCommitUser()
                + ", commitIdentifier="
                + identity.getCommitIdentifier());
      }
    }

    // Never infer NOT_PUBLISHED from latestSnapshot == expectedBaseVersion: rollback to a prior
    // snapshot erases the COMPACT snapshot while preserving the base stamp, so absent matches fail
    // closed as INDETERMINATE.
    return PaimonProbeResult.indeterminate(
        "No matching Paimon COMPACT snapshot observed for commitUser="
            + identity.getCommitUser()
            + ", commitIdentifier="
            + identity.getCommitIdentifier()
            + " (interrupted="
            + interrupted
            + ")");
  }

  private static boolean matchesCompactCommit(
      @Nullable Snapshot snapshot, PaimonCommitIdentity identity) {
    if (snapshot == null) {
      return false;
    }
    if (!identity.getCommitUser().equals(snapshot.commitUser())) {
      return false;
    }
    if (snapshot.commitIdentifier() != identity.getCommitIdentifier()) {
      return false;
    }
    return snapshot.commitKind() == Snapshot.CommitKind.COMPACT;
  }

  @Nullable
  private static SnapshotManager resolveSnapshotManager(AmoroTable<?> table) {
    Object raw = table.originalTable();
    if (raw instanceof FileStoreTable) {
      return ((FileStoreTable) raw).snapshotManager();
    }
    if (raw instanceof DataTable) {
      return ((DataTable) raw).snapshotManager();
    }
    return null;
  }

  private static <T> T runAuthenticated(AmoroTable<?> table, Callable<T> action) throws Exception {
    if (!(table instanceof PaimonTable)) {
      return action.call();
    }
    AtomicBoolean invoked = new AtomicBoolean(false);
    T result =
        ((PaimonTable) table)
            .doAs(
                () -> {
                  invoked.set(true);
                  return action.call();
                });
    // Support unstubbed Mockito PaimonTable mocks (subclass or inline) where doAs returns null
    // without running the callable.
    if (!invoked.get() && result == null) {
      return action.call();
    }
    return result;
  }

  @Nullable
  private static String nonBlankOrNull(@Nullable String value) {
    return (value == null || value.trim().isEmpty()) ? null : value;
  }

  @Nullable
  private static String firstNonNull(@Nullable String first, @Nullable String second) {
    return first != null ? first : second;
  }

  private static boolean isAsciiDigits(String raw) {
    if (raw.isEmpty()) {
      return false;
    }
    for (int i = 0; i < raw.length(); i++) {
      char c = raw.charAt(i);
      if (c < '0' || c > '9') {
        return false;
      }
    }
    return true;
  }

  @Nullable
  private static Long tryParsePositiveLongExact(String raw) {
    if (!isAsciiDigits(raw)) {
      return null;
    }
    try {
      long value = Long.parseLong(raw);
      return value > 0L ? value : null;
    } catch (NumberFormatException ignored) {
      return null;
    }
  }
}
