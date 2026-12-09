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

import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.formats.paimon.PaimonTable;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.PaimonCompactionTask;
import org.apache.amoro.formats.paimon.optimizing.PaimonMetricsSummary;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonBucketCompactionUnit;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionExecutorFactory;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionInput;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionOutput;
import org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyCompactionTask;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.OptimizingType;
import org.apache.amoro.table.TableIdentifier;

import java.lang.invoke.SerializedLambda;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * {@link TaskRecoveryCodecProvider} SPI supplying exact task recovery codecs, tolerant read-only
 * reconciliation policy, and CWE-502 deserialization allowlists for {@link TableFormat#PAIMON}.
 */
public final class PaimonTaskRecoveryCodecProvider implements TaskRecoveryCodecProvider {

  private static final Set<TableFormat> SUPPORTED_FORMATS =
      Collections.singleton(TableFormat.PAIMON);

  private static final Map<String, TaskRecoveryCodec> CODECS;

  static {
    Set<Class<?>> sharedClasses = buildSharedAllowedClasses();
    Set<Class<?>> pkExtra = new LinkedHashSet<>(sharedClasses);
    pkExtra.add(PaimonBucketCompactionUnit.class);
    pkExtra.add(OptimizingType.class);
    addOptionalClass(
        pkExtra,
        "org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyReadDependency");
    addOptionalClass(
        pkExtra,
        "org.apache.amoro.formats.paimon.optimizing.primary.PaimonPrimaryKeyReadDependency$Bucket");

    Map<String, TaskRecoveryCodec> codecs = new LinkedHashMap<>();
    codecs.put(
        PaimonCompactionExecutorFactory.class.getName(),
        TaskRecoveryCodec.builder(
                PaimonCompactionTask.class,
                PaimonCompactionInput.class,
                PaimonCompactionOutput.class,
                PaimonMetricsSummary.class)
            .allowDeserializationClasses(sharedClasses)
            .build());
    codecs.put(
        PaimonPrimaryKeyCompactionExecutorFactory.class.getName(),
        TaskRecoveryCodec.builder(
                PaimonPrimaryKeyCompactionTask.class,
                PaimonPrimaryKeyCompactionInput.class,
                PaimonPrimaryKeyCompactionOutput.class,
                PaimonMetricsSummary.class)
            .tolerantReadOnlyOutput(true)
            .allowDeserializationClasses(pkExtra)
            .build());
    CODECS = Collections.unmodifiableMap(codecs);
  }

  private static Set<Class<?>> buildSharedAllowedClasses() {
    Set<Class<?>> classes = new LinkedHashSet<>(TaskRecoveryCodec.standardJdkValueClasses());
    Collections.addAll(
        classes,
        SerializedLambda.class,
        BaseOptimizingInput.class,
        PaimonTable.class,
        TableIdentifier.class,
        TableFormat.class);
    // Optional Paimon runtime classes captured inside serialized PaimonTable payloads.
    addOptionalClasses(
        classes,
        "org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableBiMap$SerializedForm",
        "org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap$SerializedForm",
        "org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableList$SerializedForm",
        "org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableSet$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMap$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableBiMap$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableSortedMap$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableAsList$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableSet$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableSortedSet$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableEnumMap$EnumSerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableEnumSet$EnumSerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMapEntrySet$EntrySetSerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMapKeySet$KeySetSerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMapValues$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.RegularImmutableMap$KeySet$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.RegularImmutableMap$Values$SerializedForm",
        "org.apache.paimon.shade.guava30.com.google.common.collect.RegularImmutableBiMap$InverseSerializedForm",
        "org.apache.paimon.CoreOptions",
        "org.apache.paimon.catalog.CachingCatalogLoader",
        "org.apache.paimon.catalog.CatalogContext",
        "org.apache.paimon.catalog.CatalogLoader",
        "org.apache.paimon.catalog.CatalogLock",
        "org.apache.paimon.catalog.CatalogLockContext",
        "org.apache.paimon.catalog.CatalogLockFactory",
        "org.apache.paimon.catalog.FileSystemCatalogLoader",
        "org.apache.paimon.catalog.Identifier",
        "org.apache.paimon.fs.FileIO",
        "org.apache.paimon.fs.FileIOLoader",
        "org.apache.paimon.fs.Path",
        "org.apache.paimon.fs.PluginFileIO",
        "org.apache.paimon.fs.ResolvingFileIO",
        "org.apache.paimon.fs.ResolvingFileIO$CacheKey",
        "org.apache.paimon.fs.hadoop.HadoopFileIO",
        "org.apache.paimon.fs.hadoop.HadoopFileIOLoader",
        "org.apache.paimon.fs.hadoop.HadoopViewFsFileIOLoader",
        "org.apache.paimon.fs.local.LocalFileIO",
        "org.apache.paimon.fs.local.LocalFileIOLoader",
        "org.apache.paimon.hadoop.SerializableConfiguration",
        "org.apache.paimon.hive.HiveCatalogLoader",
        "org.apache.paimon.hive.HiveCatalogLockContext",
        "org.apache.paimon.hive.HiveCatalogLockFactory",
        "org.apache.paimon.hive.SerializableHiveConf",
        "org.apache.paimon.jdbc.JdbcCatalogLoader",
        "org.apache.paimon.jdbc.JdbcCatalogLockContext",
        "org.apache.paimon.jdbc.JdbcCatalogLockFactory",
        "org.apache.paimon.options.Options",
        "org.apache.paimon.oss.OSSLoader",
        "org.apache.paimon.oss.OSSLoader$OSSPluginFileIO",
        "org.apache.paimon.privilege.AllGrantedPrivilegeChecker",
        "org.apache.paimon.privilege.FileBasedPrivilegeManagerLoader",
        "org.apache.paimon.privilege.PrivilegeCheckerImpl",
        "org.apache.paimon.privilege.PrivilegeType",
        "org.apache.paimon.privilege.PrivilegedCatalogLoader",
        "org.apache.paimon.privilege.PrivilegedFileStoreTable",
        "org.apache.paimon.rest.RESTCatalogLoader",
        "org.apache.paimon.rest.RESTToken",
        "org.apache.paimon.rest.RESTTokenFileIO",
        "org.apache.paimon.s3.S3Loader",
        "org.apache.paimon.s3.S3Loader$S3PluginFileIO",
        "org.apache.paimon.schema.SchemaManager",
        "org.apache.paimon.schema.TableSchema",
        "org.apache.paimon.table.AbstractFileStoreTable",
        "org.apache.paimon.table.AppendOnlyFileStoreTable",
        "org.apache.paimon.table.CatalogEnvironment",
        "org.apache.paimon.table.DelegatedFileStoreTable",
        "org.apache.paimon.table.FallbackReadFileStoreTable",
        "org.apache.paimon.table.PrimaryKeyFileStoreTable",
        "org.apache.paimon.types.ArrayType",
        "org.apache.paimon.types.BigIntType",
        "org.apache.paimon.types.BinaryType",
        "org.apache.paimon.types.BlobType",
        "org.apache.paimon.types.BooleanType",
        "org.apache.paimon.types.CharType",
        "org.apache.paimon.types.DataField",
        "org.apache.paimon.types.DataType",
        "org.apache.paimon.types.DataTypeFamily",
        "org.apache.paimon.types.DataTypeRoot",
        "org.apache.paimon.types.DateType",
        "org.apache.paimon.types.DecimalType",
        "org.apache.paimon.types.DoubleType",
        "org.apache.paimon.types.FloatType",
        "org.apache.paimon.types.IntType",
        "org.apache.paimon.types.LocalZonedTimestampType",
        "org.apache.paimon.types.MapType",
        "org.apache.paimon.types.MultisetType",
        "org.apache.paimon.types.RowType",
        "org.apache.paimon.types.SmallIntType",
        "org.apache.paimon.types.TimeType",
        "org.apache.paimon.types.TimestampType",
        "org.apache.paimon.types.TinyIntType",
        "org.apache.paimon.types.VarBinaryType",
        "org.apache.paimon.types.VarCharType",
        "org.apache.paimon.types.VariantType",
        "org.apache.paimon.types.VectorType");
    return classes;
  }

  private static void addOptionalClasses(Collection<Class<?>> target, String... names) {
    for (String name : names) {
      addOptionalClass(target, name);
    }
  }

  private static void addOptionalClass(Collection<Class<?>> target, String className) {
    try {
      target.add(
          Class.forName(className, false, PaimonTaskRecoveryCodecProvider.class.getClassLoader()));
    } catch (ClassNotFoundException | LinkageError ignored) {
      // Optional internal implementation class or cloud SDK dependency absent from classpath.
    }
  }

  @Override
  public Set<TableFormat> supportedFormats() {
    return SUPPORTED_FORMATS;
  }

  @Override
  public Map<String, TaskRecoveryCodec> codecsByExecutorFactory() {
    return CODECS;
  }
}
