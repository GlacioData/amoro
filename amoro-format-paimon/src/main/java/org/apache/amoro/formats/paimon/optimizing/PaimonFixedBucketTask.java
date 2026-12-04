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

import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.AppendOnlyFileStoreTable;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** Exact single-bucket rewrite scope. Commit identity remains solely on PaimonCompactionInput. */
public final class PaimonFixedBucketTask {
  public static final String MISSING_FILE_METADATA = "MISSING_FILE_METADATA";
  public static final String INVALID_FILE_NAME = "INVALID_FILE_NAME";
  public static final String NEGATIVE_FILE_SIZE = "NEGATIVE_FILE_SIZE";
  public static final String EMPTY_OR_NEGATIVE_ROW_COUNT = "EMPTY_OR_NEGATIVE_ROW_COUNT";
  public static final String INVALID_FILE_SCHEMA_ID = "INVALID_FILE_SCHEMA_ID";
  public static final String INVALID_FILE_SEQUENCE = "INVALID_FILE_SEQUENCE";
  public static final String UNSUPPORTED_DELETE_ROW_COUNT = "UNSUPPORTED_DELETE_ROW_COUNT";
  public static final String UNSUPPORTED_ROW_TRACKING_FILE = "UNSUPPORTED_ROW_TRACKING_FILE";
  public static final String UNSUPPORTED_PARTIAL_WRITE_COLS = "UNSUPPORTED_PARTIAL_WRITE_COLS";
  public static final String INVALID_EXTRA_FILE_NAME = "INVALID_EXTRA_FILE_NAME";
  public static final String INVALID_EXTERNAL_PATH = "INVALID_EXTERNAL_PATH";
  public static final String INVALID_FILE_METADATA = "INVALID_FILE_METADATA";

  private final String tableId;
  private final String tablePath;
  private final BinaryRow partition;
  private final int bucket;
  private final int totalBuckets;
  private final long snapshotId;
  private final long schemaId;
  private final boolean ordered;
  private final boolean rewriteAll;
  private final OptimizingType optimizingType;
  private final PaimonAppendRewriteOptions.Source rewriteSource;
  private final String rewriteFingerprint;
  private final List<DataFileMeta> files;

  PaimonFixedBucketTask(
      String tableId,
      String tablePath,
      BinaryRow partition,
      int bucket,
      int totalBuckets,
      long snapshotId,
      long schemaId,
      boolean ordered,
      boolean rewriteAll,
      OptimizingType optimizingType,
      PaimonAppendRewriteOptions.Source rewriteSource,
      String rewriteFingerprint,
      List<DataFileMeta> files) {
    this.tableId = requireText(tableId, "tableId");
    this.tablePath = requireText(tablePath, "tablePath");
    this.partition = Objects.requireNonNull(partition, "partition").copy();
    this.bucket = bucket;
    this.totalBuckets = totalBuckets;
    this.snapshotId = snapshotId;
    this.schemaId = schemaId;
    this.ordered = ordered;
    this.rewriteAll = rewriteAll;
    this.optimizingType = Objects.requireNonNull(optimizingType, "optimizingType");
    this.rewriteSource = Objects.requireNonNull(rewriteSource, "rewriteSource");
    this.rewriteFingerprint = requireText(rewriteFingerprint, "rewriteFingerprint");
    if (bucket < 0
        || totalBuckets <= bucket
        || snapshotId <= 0
        || schemaId < 0
        || files == null
        || files.isEmpty()
        || files.size() > PaimonFixedBucketTaskSerializer.MAX_FILES) {
      throw new IllegalArgumentException("Invalid fixed-bucket task scope");
    }
    Set<String> names = new HashSet<>();
    long previousMax = -1;
    for (DataFileMeta file : files) {
      Optional<String> fileIssue = validateFileMetadata(file);
      if (fileIssue.isPresent() || !names.add(file.fileName())) {
        throw new IllegalArgumentException(
            "Invalid or duplicate fixed-bucket input file: "
                + fileIssue.orElse("DUPLICATE_INPUT_FILE"));
      }
      // Source:
      // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/BucketedAppendFileStoreWrite.java#L75-L85
      // Unordered write-only files may legally overlap sequences; ordered inputs must not.
      if (ordered && file.minSequenceNumber() <= previousMax) {
        throw new IllegalArgumentException("Ordered fixed-bucket inputs overlap or are unsorted");
      }
      previousMax = file.maxSequenceNumber();
    }
    this.files = Collections.unmodifiableList(new ArrayList<>(files));
  }

  /**
   * Validates single-file metadata invariants shared by {@code PaimonFixedBucketFileWindow}, {@link
   * PaimonFixedBucketTask}, {@link PaimonFixedBucketTaskSerializer}, {@link
   * PaimonFixedBucketOutputValidator}, and {@link PaimonFixedBucketCommitGuard}.
   *
   * <ul>
   *   <li>Leaf filenames and aligned extra index filenames must stay within the bucket directory:
   *       <a
   *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/io/DataFilePathFactory.java#L139-L155">DataFilePathFactory.java#L139-L155</a>,
   *       <a
   *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/io/DataFileMeta.java#L332-L337">DataFileMeta.java#L332-L337</a>,
   *       <a
   *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-api/src/main/java/org/apache/paimon/fs/Path.java#L114-L167">Path.java#L114-L167</a>.
   *   <li>Non-negative {@code fileSize}, positive {@code rowCount}, non-negative {@code schemaId},
   *       and ordered {@code [minSequenceNumber, maxSequenceNumber]} match Paimon append metadata
   *       and {@code compactRewrite} sequence allocation: <a
   *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/io/DataFileMeta.java#L96-L132">DataFileMeta.java#L96-L132</a>,
   *       <a
   *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/io/RowDataFileWriter.java#L100-L126">RowDataFileWriter.java#L100-L126</a>,
   *       <a
   *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaManager.java#L199">SchemaManager.java#L199</a>,
   *       <a
   *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/BaseAppendFileStoreWrite.java#L187-L224">BaseAppendFileStoreWrite.java#L187-L224</a>.
   *   <li>Zero {@code deleteRowCount}, null {@code firstRowId}, and null {@code writeCols} are
   *       required because fixed-bucket append rewrite runs without DV, row-tracking, or
   *       data-evolution partial-column readers: <a
   *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/BaseAppendFileStoreWrite.java#L160-L224">BaseAppendFileStoreWrite.java#L160-L224</a>,
   *       <a
   *       href="https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaValidation.java#L647-L670">SchemaValidation.java#L647-L670</a>.
   * </ul>
   */
  public static Optional<String> validateFileMetadata(@Nullable DataFileMeta file) {
    if (file == null) {
      return Optional.of(MISSING_FILE_METADATA);
    }
    if (!isSafeFileName(file.fileName())) {
      return Optional.of(INVALID_FILE_NAME);
    }
    if (file.fileSize() < 0) {
      return Optional.of(NEGATIVE_FILE_SIZE);
    }
    if (file.rowCount() <= 0) {
      return Optional.of(EMPTY_OR_NEGATIVE_ROW_COUNT);
    }
    if (file.schemaId() < 0) {
      return Optional.of(INVALID_FILE_SCHEMA_ID);
    }
    if (file.minSequenceNumber() < 0 || file.maxSequenceNumber() < file.minSequenceNumber()) {
      return Optional.of(INVALID_FILE_SEQUENCE);
    }
    if (file.deleteRowCount() == null || file.deleteRowCount().orElse(0L) != 0L) {
      return Optional.of(UNSUPPORTED_DELETE_ROW_COUNT);
    }
    if (file.firstRowId() != null) {
      return Optional.of(UNSUPPORTED_ROW_TRACKING_FILE);
    }
    if (file.writeCols() != null) {
      return Optional.of(UNSUPPORTED_PARTIAL_WRITE_COLS);
    }
    if (file.extraFiles() == null || !allSafeFileNames(file.extraFiles())) {
      return Optional.of(INVALID_EXTRA_FILE_NAME);
    }
    if (file.externalPath() == null
        || (file.externalPath().isPresent() && file.externalPath().get().isEmpty())) {
      return Optional.of(INVALID_EXTERNAL_PATH);
    }
    if (!hasCompleteStructuralMetadata(file)) {
      return Optional.of(INVALID_FILE_METADATA);
    }
    return Optional.empty();
  }

  public static boolean isSafeFileName(@Nullable String name) {
    return name != null
        && !name.isEmpty()
        && !name.equals(".")
        && !name.equals("..")
        && !name.contains("/")
        && !name.contains("\\")
        && !name.contains(":")
        && name.indexOf(0) < 0;
  }

  private static boolean allSafeFileNames(List<String> names) {
    for (String name : names) {
      if (!isSafeFileName(name)) {
        return false;
      }
    }
    return true;
  }

  private static boolean hasCompleteStructuralMetadata(DataFileMeta file) {
    return file.minKey() != null
        && file.maxKey() != null
        && hasCompleteStats(file.keyStats())
        && hasCompleteStats(file.valueStats())
        && file.creationTime() != null
        && file.fileSource() != null
        && (file.valueStatsCols() == null
            || file.valueStatsCols().stream().allMatch(Objects::nonNull));
  }

  private static boolean hasCompleteStats(@Nullable SimpleStats stats) {
    return stats != null
        && stats.minValues() != null
        && stats.maxValues() != null
        && stats.nullCounts() != null;
  }

  public static PaimonFixedBucketTask from(
      PaimonTable wrapper,
      List<ManifestEntry> entries,
      long snapshotId,
      OptimizingType optimizingType,
      PaimonAppendRewriteOptions rewriteOptions) {
    return from(wrapper, entries, snapshotId, optimizingType, rewriteOptions, binding(wrapper));
  }

  public static PaimonFixedBucketTask from(
      PaimonTable wrapper,
      List<ManifestEntry> entries,
      long snapshotId,
      OptimizingType optimizingType,
      PaimonAppendRewriteOptions rewriteOptions,
      Binding expectedBinding) {
    if (!(wrapper.originalTable() instanceof AppendOnlyFileStoreTable)) {
      throw new IllegalArgumentException("Fixed task requires AppendOnlyFileStoreTable");
    }
    if (entries == null
        || entries.isEmpty()
        || entries.size() > PaimonFixedBucketTaskSerializer.MAX_FILES) {
      throw new IllegalArgumentException("Fixed task requires manifest inputs");
    }
    ManifestEntry first = entries.get(0);
    // Same SHA, paimon-core/src/main/java/org/apache/paimon/manifest/FileEntry.java:49.
    // Keep the manifest bucket identity, never infer a synthetic bucket from a partition path.
    for (ManifestEntry entry : entries) {
      if (entry.kind() != FileKind.ADD
          || !entry.partition().equals(first.partition())
          || entry.bucket() != first.bucket()
          || entry.totalBuckets() != first.totalBuckets()
          || entry.totalBuckets() != expectedBinding.totalBuckets) {
        throw new IllegalArgumentException("Mixed or incompatible manifest bucket layout");
      }
    }
    PaimonFixedBucketTask task =
        new PaimonFixedBucketTask(
            expectedBinding.tableId,
            expectedBinding.tablePath,
            first.partition(),
            first.bucket(),
            first.totalBuckets(),
            snapshotId,
            expectedBinding.schemaId,
            expectedBinding.ordered,
            rewriteOptions.fullRewriteAllFiles(),
            optimizingType,
            rewriteOptions.source(),
            expectedBinding.fingerprint,
            entries.stream().map(ManifestEntry::file).collect(Collectors.toList()));
    task.validateBinding(expectedBinding);
    return task;
  }

  /** Check both freshly-built inputs and deserialized inputs before any writer is created. */
  public void validateBinding(PaimonTable wrapper) {
    validateBinding(binding(wrapper));
  }

  public static Binding binding(PaimonTable wrapper) {
    if (wrapper == null || !(wrapper.originalTable() instanceof AppendOnlyFileStoreTable)) {
      throw new IllegalArgumentException("Fixed task requires a bound Append table");
    }
    return new Binding(wrapper, (AppendOnlyFileStoreTable) wrapper.originalTable());
  }

  public void validateBinding(Binding expected) {
    Objects.requireNonNull(expected, "expected");
    if (!tableId.equals(expected.tableId)
        || !tablePath.equals(expected.tablePath)
        || schemaId != expected.schemaId
        || totalBuckets != expected.totalBuckets
        || ordered != expected.ordered
        || partition.getFieldCount() != expected.partitionArity
        || rewriteAll != expected.rewriteOptions.fullRewriteAllFiles()
        || rewriteSource != expected.rewriteOptions.source()
        || !rewriteFingerprint.equals(expected.fingerprint)) {
      throw new IllegalArgumentException("Fixed task table identity or execution binding mismatch");
    }
  }

  public static final class Binding {
    private final String tableId;
    private final String tablePath;
    private final long schemaId;
    private final int totalBuckets;
    private final boolean ordered;
    private final int partitionArity;
    private final PaimonAppendRewriteOptions rewriteOptions;
    private final String fingerprint;

    private Binding(PaimonTable wrapper, AppendOnlyFileStoreTable table) {
      java.util.Map<String, String> properties = wrapper.properties();
      if (PaimonAppendCapabilities.fixedBucketRejection(table).isPresent()
          || !PaimonOptimizingEligibility.isEligible(properties)) {
        throw new IllegalArgumentException("Bound fixed task options are not eligible");
      }
      this.rewriteOptions = PaimonAppendRewriteOptions.from(properties);
      this.tableId = wrapper.id().toString();
      this.tablePath = table.location().toString();
      this.schemaId = table.schema().id();
      this.totalBuckets = table.coreOptions().bucket();
      this.ordered = table.coreOptions().bucketAppendOrdered();
      this.partitionArity = table.schema().partitionKeys().size();
      this.fingerprint = PaimonAppendCapabilities.rewriteFingerprint(table);
    }

    public String fingerprint() {
      return fingerprint;
    }
  }

  private static String requireText(String value, String name) {
    if (value == null || value.isEmpty()) {
      throw new IllegalArgumentException("Missing " + name);
    }
    return value;
  }

  public String tableId() {
    return tableId;
  }

  public String tablePath() {
    return tablePath;
  }

  public BinaryRow partition() {
    return partition.copy();
  }

  public int bucket() {
    return bucket;
  }

  public int totalBuckets() {
    return totalBuckets;
  }

  public long snapshotId() {
    return snapshotId;
  }

  public long schemaId() {
    return schemaId;
  }

  public boolean ordered() {
    return ordered;
  }

  public boolean rewriteAll() {
    return rewriteAll;
  }

  public OptimizingType optimizingType() {
    return optimizingType;
  }

  public PaimonAppendRewriteOptions.Source rewriteSource() {
    return rewriteSource;
  }

  public String rewriteFingerprint() {
    return rewriteFingerprint;
  }

  public List<DataFileMeta> files() {
    return files;
  }

  PaimonFixedBucketTask withFiles(List<DataFileMeta> subset) {
    return new PaimonFixedBucketTask(
        tableId,
        tablePath,
        partition,
        bucket,
        totalBuckets,
        snapshotId,
        schemaId,
        ordered,
        rewriteAll,
        optimizingType,
        rewriteSource,
        rewriteFingerprint,
        subset);
  }
}
