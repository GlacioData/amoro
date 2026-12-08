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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.operation.RestoreFiles;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SerializationUtils;

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Immutable, format-private evidence of the files and DV state restored by an executor. */
final class PaimonPrimaryKeyReadDependency implements Serializable {
  private static final long serialVersionUID = 1L;
  private static final int DIGEST_BUFFER_BYTES = 256;
  private static final ThreadLocal<SignatureStream> DIGEST =
      ThreadLocal.withInitial(SignatureStream::new);

  final int version;
  final String location;
  final String uuid;
  final String branch;
  final long snapshotId;
  final List<Bucket> buckets;
  // Null in legacy payloads and for MINOR/MAJOR. Scope membership comes from the task units.
  final String fullTargetIdentity;
  final Boolean fullDeletionVectors;

  static boolean isBucketedDeletionVectorMode(FileStoreTable table) {
    if (table == null) {
      return false;
    }
    // Paimon 1.4.2 supports bucketed deletion vectors on both HASH_FIXED and HASH_DYNAMIC,
    // while ConflictDetection skips bucketed DV checks and IndexManifestFileHandler's
    // BucketedCombiner replaces the entire bucket's DV index on commit:
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/schema/SchemaValidation.java#L605-L607
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/KeyValueFileStore.java#L170-L177
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/operation/commit/ConflictDetection.java#L229-L250
    // https://github.com/apache/paimon/blob/ac223f47d916f4c8e9c07fd1745db448e4e7d0d8/paimon-core/src/main/java/org/apache/paimon/index/IndexManifestFileHandler.java#L485-L489
    BucketMode mode = table.bucketMode();
    return (mode == BucketMode.HASH_FIXED || mode == BucketMode.HASH_DYNAMIC)
        && CoreOptions.fromMap(table.options()).deletionVectorsEnabled();
  }

  static boolean required(FileStoreTable table) {
    return isBucketedDeletionVectorMode(table);
  }

  PaimonPrimaryKeyReadDependency(
      FileStoreTable table, long snapshotId, Map<BinaryRow, Map<Integer, RestoreFiles>> restored) {
    this(table, snapshotId, restored, null);
  }

  PaimonPrimaryKeyReadDependency(
      FileStoreTable table,
      long snapshotId,
      Map<BinaryRow, Map<Integer, RestoreFiles>> restored,
      String fullTargetIdentity) {
    this.fullTargetIdentity = fullTargetIdentity;
    this.fullDeletionVectors = fullTargetIdentity == null ? null : required(table);
    this.version = 1;
    this.location = table.location().toString();
    this.uuid = table.uuid();
    this.branch = table.snapshotManager().branch();
    this.snapshotId = snapshotId;
    List<Bucket> captured = new ArrayList<>();
    restored.forEach(
        (partition, files) ->
            files.forEach((bucket, state) -> captured.add(new Bucket(partition, bucket, state))));
    this.buckets = Collections.unmodifiableList(captured);
  }

  static final class Bucket implements Serializable {
    private static final long serialVersionUID = 1L;
    private final byte[] partitionBytes;
    final int bucket;
    final Integer totalBuckets;
    final Set<String> files;
    final Set<String> deletionVectors;

    Bucket(BinaryRow partition, int bucket, RestoreFiles restored) {
      this.partitionBytes = SerializationUtils.serializeBinaryRow(partition);
      this.bucket = bucket;
      this.totalBuckets = restored.totalBuckets();
      this.files =
          Collections.unmodifiableSet(
              restored.dataFiles().stream()
                  .map(PaimonPrimaryKeyReadDependency::fileIdentity)
                  .collect(Collectors.toSet()));
      this.deletionVectors =
          Collections.unmodifiableSet(dvIdentities(restored.deleteVectorsIndex()));
    }

    BinaryRow partition() {
      return SerializationUtils.deserializeBinaryRow(partitionBytes);
    }
  }

  // Statistics may be dropped by restore scans. Compare immutable read semantics instead.
  static String fileIdentity(DataFileMeta file) {
    return digest(
        out -> {
          string(out, file.fileName());
          string(out, file.externalPath().orElse(null));
          out.writeInt(file.level());
          out.writeLong(file.schemaId());
          out.writeLong(file.fileSize());
          out.writeLong(file.rowCount());
          out.writeLong(file.minSequenceNumber());
          out.writeLong(file.maxSequenceNumber());
        });
  }

  static Set<String> dvIdentities(List<IndexFileMeta> indexes) {
    Set<String> identities = new HashSet<>();
    if (indexes != null) {
      for (IndexFileMeta index : indexes) {
        identities.add(
            digest(
                out -> {
                  string(out, index.indexType());
                  string(out, index.fileName());
                  string(out, index.externalPath());
                  out.writeLong(index.fileSize());
                  out.writeLong(index.rowCount());
                  Map<String, DeletionVectorMeta> dvRanges = index.dvRanges();
                  out.writeBoolean(dvRanges != null);
                  if (dvRanges != null) {
                    out.writeInt(dvRanges.size());
                    for (Map.Entry<String, DeletionVectorMeta> entry : orderedRanges(dvRanges)) {
                      string(out, entry.getKey());
                      DeletionVectorMeta meta = entry.getValue();
                      string(out, meta.dataFileName());
                      out.writeInt(meta.offset());
                      out.writeInt(meta.length());
                      out.writeBoolean(meta.cardinality() != null);
                      if (meta.cardinality() != null) {
                        out.writeLong(meta.cardinality());
                      }
                    }
                  }
                }));
      }
    }
    return identities;
  }

  private static Collection<Map.Entry<String, DeletionVectorMeta>> orderedRanges(
      Map<String, DeletionVectorMeta> ranges) {
    if (ranges.size() < 2) {
      return ranges.entrySet();
    }
    List<Map.Entry<String, DeletionVectorMeta>> sorted = new ArrayList<>(ranges.entrySet());
    sorted.sort(Map.Entry.comparingByKey());
    return sorted;
  }

  private static void string(DataOutputStream out, String value) throws IOException {
    out.writeBoolean(value != null);
    if (value != null) {
      byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
      out.writeInt(bytes.length);
      out.write(bytes);
    }
  }

  private static String digest(IdentityWriter writer) {
    SignatureStream stream = DIGEST.get();
    stream.reset();
    try {
      writer.write(stream.output);
      stream.output.flush();
      return Base64.getEncoder().encodeToString(stream.digest.digest());
    } catch (IOException e) {
      throw new IllegalStateException("Cannot encode primary-key read dependency", e);
    } finally {
      stream.reset();
    }
  }

  private static final class SignatureStream extends BufferedOutputStream {
    private final MessageDigest digest;
    private final DataOutputStream output = new DataOutputStream(this);

    private SignatureStream() {
      this(sha256());
    }

    private SignatureStream(MessageDigest digest) {
      super(new DigestSink(digest), DIGEST_BUFFER_BYTES);
      this.digest = digest;
    }

    private void reset() {
      count = 0;
      digest.reset();
    }

    private static MessageDigest sha256() {
      try {
        return MessageDigest.getInstance("SHA-256");
      } catch (NoSuchAlgorithmException e) {
        throw new IllegalStateException("Cannot encode primary-key read dependency", e);
      }
    }
  }

  private static final class DigestSink extends OutputStream {
    private final MessageDigest digest;

    private DigestSink(MessageDigest digest) {
      this.digest = digest;
    }

    @Override
    public void write(int b) {
      digest.update((byte) b);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      digest.update(b, off, len);
    }
  }

  @FunctionalInterface
  private interface IdentityWriter {
    void write(DataOutputStream out) throws IOException;
  }
}
