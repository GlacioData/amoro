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

package org.apache.amoro.formats.paimon.optimizing.plan;

import org.apache.amoro.formats.paimon.optimizing.health.PaimonAppendSnapshotAnalysis.PlannerFile;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.source.DeletionFile;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

final class PaimonFileCandidate {

  private final BinaryRow partition;
  private final int bucket;
  private final int level;
  @Nullable private final DataFileMeta file;
  private final String fileName;
  @Nullable private final String externalPath;
  private final List<String> extraFiles;
  private final int embeddedIndexLength;
  private final int embeddedIndexHash;
  private final long fileSize;
  private final long rowCount;
  private final String dvGroupKey;
  private final boolean hasDeletionVector;
  private final boolean smallFile;
  private final boolean undersizedFile;
  private final boolean highDeleteRatio;

  private PaimonFileCandidate(
      BinaryRow partition,
      int bucket,
      int level,
      @Nullable DataFileMeta file,
      String fileName,
      @Nullable String externalPath,
      List<String> extraFiles,
      int embeddedIndexLength,
      int embeddedIndexHash,
      long fileSize,
      long rowCount,
      String dvGroupKey,
      boolean hasDeletionVector,
      boolean smallFile,
      boolean undersizedFile,
      boolean highDeleteRatio) {
    this.partition = partition;
    this.bucket = bucket;
    this.level = level;
    this.file = file;
    this.fileName = Objects.requireNonNull(fileName, "fileName");
    this.externalPath = externalPath;
    this.extraFiles = extraFiles;
    this.embeddedIndexLength = embeddedIndexLength;
    this.embeddedIndexHash = embeddedIndexHash;
    this.fileSize = fileSize;
    this.rowCount = rowCount;
    this.dvGroupKey = dvGroupKey;
    this.hasDeletionVector = hasDeletionVector;
    this.smallFile = smallFile;
    this.undersizedFile = undersizedFile;
    this.highDeleteRatio = highDeleteRatio;
  }

  static PaimonFileCandidate from(
      BinaryRow partition,
      DataFileMeta file,
      PaimonPlanContext context,
      @Nullable DeletionFile deletionFile,
      @Nullable String dvGroupKey) {
    byte[] embeddedIndex = file.embeddedIndex();
    return create(
        partition,
        0,
        file.level(),
        file,
        file.fileName(),
        file.externalPath().orElse(null),
        immutableExtraFiles(file.extraFiles()),
        embeddedIndex == null ? -1 : embeddedIndex.length,
        embeddedIndex == null ? 0 : Arrays.hashCode(embeddedIndex),
        file.fileSize(),
        file.rowCount(),
        file.deleteRowCount().orElse(null),
        context,
        deletionFile,
        dvGroupKey);
  }

  static PaimonFileCandidate fromScalar(
      BinaryRow partition,
      DataFileMeta file,
      PaimonPlanContext context,
      @Nullable DeletionFile deletionFile,
      @Nullable String dvGroupKey) {
    byte[] embeddedIndex = file.embeddedIndex();
    return create(
        partition,
        0,
        file.level(),
        null,
        file.fileName(),
        file.externalPath().orElse(null),
        immutableExtraFiles(file.extraFiles()),
        embeddedIndex == null ? -1 : embeddedIndex.length,
        embeddedIndex == null ? 0 : Arrays.hashCode(embeddedIndex),
        file.fileSize(),
        file.rowCount(),
        file.deleteRowCount().orElse(null),
        context,
        deletionFile,
        dvGroupKey);
  }

  static PaimonFileCandidate fromFact(
      BinaryRow partition, PlannerFile fact, PaimonPlanContext context) {
    return create(
        partition,
        fact.bucket(),
        fact.level(),
        fact.file(),
        fact.fileName(),
        fact.externalPath(),
        fact.extraFiles(),
        fact.embeddedIndexLength(),
        fact.embeddedIndexHash(),
        fact.fileSize(),
        fact.rowCount(),
        fact.deleteRowCount(),
        context,
        fact.deletionFile(),
        fact.dvGroupKey());
  }

  private static List<String> immutableExtraFiles(@Nullable List<String> extraFiles) {
    if (extraFiles == null || extraFiles.isEmpty()) {
      return Collections.emptyList();
    }
    return Collections.unmodifiableList(new ArrayList<>(extraFiles));
  }

  private static PaimonFileCandidate create(
      BinaryRow partition,
      int bucket,
      int level,
      @Nullable DataFileMeta file,
      String fileName,
      @Nullable String externalPath,
      List<String> extraFiles,
      int embeddedIndexLength,
      int embeddedIndexHash,
      long fileSize,
      long rowCount,
      @Nullable Long deleteRowCount,
      PaimonPlanContext context,
      @Nullable DeletionFile deletionFile,
      @Nullable String dvGroupKey) {
    boolean small = fileSize < context.smallFileBoundary();
    boolean undersized = fileSize >= context.smallFileBoundary() && fileSize < context.targetSize();
    boolean highDelete = isHighDeleteRatio(rowCount, deleteRowCount, deletionFile, context);
    String groupKey =
        deletionFile == null ? null : dvGroupKey == null ? deletionFile.path() : dvGroupKey;
    return new PaimonFileCandidate(
        partition,
        bucket,
        level,
        file,
        fileName,
        externalPath,
        extraFiles,
        embeddedIndexLength,
        embeddedIndexHash,
        fileSize,
        rowCount,
        groupKey,
        deletionFile != null,
        small,
        undersized,
        highDelete);
  }

  static boolean isProblemFile(
      DataFileMeta file, PaimonPlanContext context, @Nullable DeletionFile deletionFile) {
    long size = file.fileSize();
    if (size < context.smallFileBoundary() || size < context.targetSize()) {
      return true;
    }
    return isHighDeleteRatio(
        file.rowCount(), file.deleteRowCount().orElse(null), deletionFile, context);
  }

  private static boolean isHighDeleteRatio(
      long rowCount,
      @Nullable Long deleteRowCount,
      @Nullable DeletionFile deletionFile,
      PaimonPlanContext context) {
    if (deletionFile != null) {
      Long cardinality = deletionFile.cardinality();
      return cardinality == null || cardinality > rowCount * context.deleteRatioThreshold();
    }
    return deleteRowCount != null && deleteRowCount > rowCount * context.deleteRatioThreshold();
  }

  PaimonFileCandidate withFile(DataFileMeta hydratedFile) {
    Objects.requireNonNull(hydratedFile, "hydratedFile");
    byte[] embeddedIndex = hydratedFile.embeddedIndex();
    return new PaimonFileCandidate(
        partition,
        bucket,
        hydratedFile.level(),
        hydratedFile,
        hydratedFile.fileName(),
        hydratedFile.externalPath().orElse(null),
        immutableExtraFiles(hydratedFile.extraFiles()),
        embeddedIndex == null ? -1 : embeddedIndex.length,
        embeddedIndex == null ? 0 : Arrays.hashCode(embeddedIndex),
        hydratedFile.fileSize(),
        hydratedFile.rowCount(),
        dvGroupKey,
        hasDeletionVector,
        smallFile,
        undersizedFile,
        highDeleteRatio);
  }

  BinaryRow partition() {
    return partition.copy();
  }

  int bucket() {
    return bucket;
  }

  int level() {
    return level;
  }

  @Nullable
  DataFileMeta file() {
    return file;
  }

  String fileName() {
    return fileName;
  }

  @Nullable
  String externalPath() {
    return externalPath;
  }

  List<String> extraFiles() {
    return extraFiles;
  }

  int embeddedIndexLength() {
    return embeddedIndexLength;
  }

  int embeddedIndexHash() {
    return embeddedIndexHash;
  }

  long fileSize() {
    return fileSize;
  }

  long rowCount() {
    return rowCount;
  }

  @Nullable
  String dvGroupKey() {
    return dvGroupKey;
  }

  boolean hasDeletionVector() {
    return hasDeletionVector;
  }

  boolean isSmallFile() {
    return smallFile;
  }

  boolean isUndersizedFile() {
    return undersizedFile;
  }

  boolean isHighDeleteRatio() {
    return highDeleteRatio;
  }

  boolean isProblemFile() {
    return smallFile || undersizedFile || highDeleteRatio;
  }
}
