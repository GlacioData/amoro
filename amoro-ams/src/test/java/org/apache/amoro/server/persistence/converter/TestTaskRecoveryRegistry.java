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

package org.apache.amoro.server.persistence.converter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionExecutorFactory;
import org.apache.amoro.hive.optimizing.MixedHiveRewriteExecutorFactory;
import org.apache.amoro.io.AuthenticatedFileIOAdapter;
import org.apache.amoro.optimizing.IcebergRewriteExecutorFactory;
import org.apache.amoro.optimizing.MixedIcebergRewriteExecutorFactory;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.io.ResolvingFileIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** Unit tests for SPI-backed {@link TaskRecoveryRegistry}. */
class TestTaskRecoveryRegistry {

  @Test
  void resolvesLegacyDefaultFactoriesViaFormatSpiRegistrations() {
    TaskRecoveryRegistry registry = TaskRecoveryRegistry.instance();

    assertEquals(
        Optional.of(IcebergRewriteExecutorFactory.class.getName()),
        registry.legacyDefaultExecutorFactory(TableFormat.ICEBERG));
    assertEquals(
        Optional.of(MixedIcebergRewriteExecutorFactory.class.getName()),
        registry.legacyDefaultExecutorFactory(TableFormat.MIXED_ICEBERG));
    assertEquals(
        Optional.of(MixedHiveRewriteExecutorFactory.class.getName()),
        registry.legacyDefaultExecutorFactory(TableFormat.MIXED_HIVE));
    assertEquals(Optional.empty(), registry.legacyDefaultExecutorFactory(TableFormat.PAIMON));

    TableFormat custom = TableFormat.register("TEST_UNKNOWN_FORMAT_FOR_RECOVERY_REGISTRY");
    assertEquals(Optional.empty(), registry.legacyDefaultExecutorFactory(custom));
    assertFalse(registry.allowsLegacyMissingFactory(TableFormat.PAIMON));
    assertFalse(registry.allowsLegacyMissingFactory(custom));
    assertTrue(registry.allowsLegacyMissingFactory(TableFormat.ICEBERG));
  }

  @Test
  void resolvesRegisteredFormatCodecsIncludingPaimonTolerantPkAndRejectsUnknownFactory() {
    TaskRecoveryRegistry registry = TaskRecoveryRegistry.instance();

    TaskRecoveryCodec append =
        registry.resolve(PaimonCompactionExecutorFactory.class.getName(), TableFormat.PAIMON);
    assertFalse(append.isTolerantReadOnlyOutput());

    TaskRecoveryCodec pk =
        registry.resolve(
            PaimonPrimaryKeyCompactionExecutorFactory.class.getName(), TableFormat.PAIMON);
    assertTrue(pk.isTolerantReadOnlyOutput());

    assertFalse(
        registry
            .resolve(IcebergRewriteExecutorFactory.class.getName(), TableFormat.ICEBERG)
            .isTolerantReadOnlyOutput());
    assertFalse(
        registry
            .resolve(MixedHiveRewriteExecutorFactory.class.getName(), TableFormat.MIXED_HIVE)
            .isTolerantReadOnlyOutput());

    assertThrows(IllegalArgumentException.class, () -> registry.resolve("com.example.Unknown"));
  }

  @Test
  void icebergCodecAllowsVisitedResolvingS3AndOssFileIoGraphsOnAmsClasspath(@TempDir Path tempDir)
      throws Exception {
    TaskRecoveryCodec codec =
        TaskRecoveryRegistry.instance()
            .resolve(IcebergRewriteExecutorFactory.class.getName(), TableFormat.ICEBERG);
    assertTrue(codec.isClassAllowed("org.apache.iceberg.aws.s3.S3FileIO"));

    ResolvingFileIO visitedS3AndLocal = new ResolvingFileIO();
    Map<String, String> props = new HashMap<>();
    props.put("warehouse", tempDir.toUri().toString());
    props.put("s3.endpoint", "http://127.0.0.1:9000");
    props.put("s3.access-key-id", "test-ak");
    props.put("s3.secret-access-key", "test-sk");
    props.put("client.region", "us-east-1");
    visitedS3AndLocal.initialize(props);
    visitedS3AndLocal.setConf(new Configuration());
    visitedS3AndLocal.newInputFile(tempDir.resolve("ams_local.parquet").toUri().toString());
    visitedS3AndLocal.newInputFile("s3://test-bucket/ams_s3.parquet");

    assertAllSerializedClassesAllowed(codec, new AuthenticatedFileIOAdapter(visitedS3AndLocal));

    if (isClassPresent("com.aliyun.oss.OSS")) {
      assertTrue(codec.isClassAllowed("org.apache.iceberg.aliyun.oss.OSSFileIO"));
      org.apache.iceberg.aliyun.oss.OSSFileIO ossFileIO =
          new org.apache.iceberg.aliyun.oss.OSSFileIO();
      Map<String, String> ossProps = new HashMap<>();
      ossProps.put("oss.endpoint", "http://127.0.0.1:9000");
      ossProps.put("client.access-key-id", "test-ak");
      ossProps.put("client.access-key-secret", "test-sk");
      ossFileIO.initialize(ossProps);
      assertAllSerializedClassesAllowed(codec, new AuthenticatedFileIOAdapter(ossFileIO));
    }
  }

  private static boolean isClassPresent(String className) {
    try {
      Class.forName(className, false, TestTaskRecoveryRegistry.class.getClassLoader());
      return true;
    } catch (ClassNotFoundException | LinkageError ignored) {
      return false;
    }
  }

  private static void assertAllSerializedClassesAllowed(TaskRecoveryCodec codec, Object payload)
      throws Exception {
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(bos);
        ObjectOutputStream oos = new ObjectOutputStream(gzip)) {
      oos.writeObject(payload);
    }
    List<String> disallowed = new ArrayList<>();
    try (GZIPInputStream gunzip = new GZIPInputStream(new ByteArrayInputStream(bos.toByteArray()));
        ObjectInputStream ois =
            new ObjectInputStream(gunzip) {
              @Override
              protected Class<?> resolveClass(ObjectStreamClass desc)
                  throws IOException, ClassNotFoundException {
                String className = desc.getName();
                if (!codec.isClassAllowed(className)) {
                  disallowed.add(className);
                }
                return super.resolveClass(desc);
              }
            }) {
      ois.readObject();
    }
    assertTrue(
        disallowed.isEmpty(),
        "Missing serialized classes from TaskRecoveryCodec allowlist: " + disallowed);
  }

  @Test
  void failsFastOnConflictingExecutorFactoryRegistrations() {
    TaskRecoveryCodec first =
        TaskRecoveryCodec.builder(
                RewriteStageTask.class,
                RewriteFilesInput.class,
                RewriteFilesOutput.class,
                TaskMetricsSummary.class)
            .build();
    TaskRecoveryCodec second =
        TaskRecoveryCodec.builder(
                RewriteStageTask.class,
                RewriteFilesInput.class,
                RewriteFilesOutput.class,
                TaskMetricsSummary.class)
            .tolerantReadOnlyOutput(true)
            .build();

    TaskRecoveryCodecProvider p1 = singleProvider("com.example.SharedFactory", first);
    TaskRecoveryCodecProvider p2 = singleProvider("com.example.SharedFactory", second);

    assertThrows(
        IllegalStateException.class, () -> new TaskRecoveryRegistry(Arrays.asList(p1, p2)));
  }

  private static TaskRecoveryCodecProvider singleProvider(
      String factoryImpl, TaskRecoveryCodec codec) {
    return new TaskRecoveryCodecProvider() {
      @Override
      public Set<TableFormat> supportedFormats() {
        return Collections.emptySet();
      }

      @Override
      public Map<String, TaskRecoveryCodec> codecsByExecutorFactory() {
        return Collections.singletonMap(factoryImpl, codec);
      }
    };
  }
}
