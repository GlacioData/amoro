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

import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.data.DataFileType;
import org.apache.amoro.data.DataTreeNode;
import org.apache.amoro.data.DefaultKeyedFile;
import org.apache.amoro.data.PrimaryKeyedFile;
import org.apache.amoro.io.AuthenticatedFileIO;
import org.apache.amoro.io.AuthenticatedFileIOAdapter;
import org.apache.amoro.io.AuthenticatedHadoopFileIO;
import org.apache.amoro.io.RecoverableHadoopFileIO;
import org.apache.amoro.io.TableTrashManager;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.IcebergRewriteExecutorFactory;
import org.apache.amoro.optimizing.MetricsSummary;
import org.apache.amoro.optimizing.MixedIcebergRewriteExecutorFactory;
import org.apache.amoro.optimizing.RewriteFilesInput;
import org.apache.amoro.optimizing.RewriteFilesOutput;
import org.apache.amoro.optimizing.RewriteStageTask;
import org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableSet;
import org.apache.amoro.table.BasicKeyedTable;
import org.apache.amoro.table.BasicUnkeyedTable;
import org.apache.amoro.table.KeyedTable;
import org.apache.amoro.table.MixedTable;
import org.apache.amoro.table.PrimaryKeySpec;
import org.apache.amoro.table.TableIdentifier;
import org.apache.amoro.table.TableMetaStore;
import org.apache.amoro.table.UnkeyedTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SerializableTable;
import org.apache.iceberg.SortDirection;
import org.apache.iceberg.SortField;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.encryption.PlaintextEncryptionManager;
import org.apache.iceberg.encryption.StandardEncryptionManager;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hadoop.SerializableConfiguration;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.SerializableMap;
import org.apache.iceberg.util.SerializableSupplier;

import java.lang.invoke.SerializedLambda;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * {@link TaskRecoveryCodecProvider} SPI supplying exact task recovery codecs and CWE-502
 * deserialization allowlists for {@link TableFormat#ICEBERG} and {@link TableFormat#MIXED_ICEBERG}.
 */
public final class IcebergTaskRecoveryCodecProvider implements TaskRecoveryCodecProvider {

  private static final Set<TableFormat> SUPPORTED_FORMATS =
      ImmutableSet.of(TableFormat.ICEBERG, TableFormat.MIXED_ICEBERG);

  private static final Map<String, TaskRecoveryCodec> CODECS;

  static {
    TaskRecoveryCodec rewriteCodec = createRewriteCodec(Collections.emptySet());
    Map<String, TaskRecoveryCodec> codecs = new LinkedHashMap<>();
    codecs.put(IcebergRewriteExecutorFactory.class.getName(), rewriteCodec);
    codecs.put(MixedIcebergRewriteExecutorFactory.class.getName(), rewriteCodec);
    CODECS = Collections.unmodifiableMap(codecs);
  }

  /**
   * Builds a {@link TaskRecoveryCodec} for Iceberg-backed {@link RewriteStageTask} payloads,
   * merging any format-specific subclasses supplied by downstream extensions (such as Mixed-Hive).
   */
  public static TaskRecoveryCodec createRewriteCodec(Collection<? extends Class<?>> extraClasses) {
    Set<Class<?>> allowed = new LinkedHashSet<>();
    addSharedRewriteClasses(allowed);
    if (extraClasses != null) {
      allowed.addAll(extraClasses);
    }
    return TaskRecoveryCodec.builder(
            RewriteStageTask.class,
            RewriteFilesInput.class,
            RewriteFilesOutput.class,
            MetricsSummary.class)
        .allowDeserializationClasses(allowed)
        .build();
  }

  private static void addSharedRewriteClasses(Set<Class<?>> classes) {
    classes.addAll(TaskRecoveryCodec.standardJdkValueClasses());
    Collections.addAll(
        classes,
        Pattern.class,
        SerializedLambda.class,
        BaseOptimizingInput.class,
        RewriteStageTask.class,
        RewriteFilesInput.class,
        RewriteFilesOutput.class,
        MetricsSummary.class,
        ContentFile.class,
        DataFile.class,
        DeleteFile.class,
        StructLike.class,
        FileContent.class,
        FileFormat.class,
        MetricsModes.class,
        PartitionData.class,
        PartitionField.class,
        PartitionSpec.class,
        SortOrder.class,
        SortField.class,
        SortDirection.class,
        NullOrder.class,
        Schema.class,
        Metrics.class,
        BaseTable.class,
        SerializableTable.class,
        SerializableMap.class,
        SerializableSupplier.class,
        Transform.class,
        Type.class,
        Type.NestedType.class,
        Type.PrimitiveType.class,
        Type.TypeID.class,
        Types.BinaryType.class,
        Types.BooleanType.class,
        Types.DateType.class,
        Types.DecimalType.class,
        Types.DoubleType.class,
        Types.FixedType.class,
        Types.FloatType.class,
        Types.IntegerType.class,
        Types.ListType.class,
        Types.LongType.class,
        Types.MapType.class,
        Types.NestedField.class,
        Types.StringType.class,
        Types.StructType.class,
        Types.TimeType.class,
        Types.TimestampType.class,
        Types.UUIDType.class,
        PlaintextEncryptionManager.class,
        StandardEncryptionManager.class,
        ResolvingFileIO.class,
        HadoopFileIO.class,
        SerializableConfiguration.class,
        MixedTable.class,
        UnkeyedTable.class,
        KeyedTable.class,
        BasicUnkeyedTable.class,
        BasicKeyedTable.class,
        BasicKeyedTable.BaseInternalTable.class,
        BasicKeyedTable.ChangeInternalTable.class,
        DefaultKeyedFile.class,
        DefaultKeyedFile.FileMeta.class,
        DataFileType.class,
        DataTreeNode.class,
        PrimaryKeyedFile.class,
        PrimaryKeySpec.class,
        PrimaryKeySpec.PrimaryKeyField.class,
        TableIdentifier.class,
        TableMetaStore.class,
        TableFormat.class,
        AuthenticatedFileIO.class,
        AuthenticatedFileIOAdapter.class,
        AuthenticatedHadoopFileIO.class,
        RecoverableHadoopFileIO.class,
        TableTrashManager.class);
    addOptionalClass(classes, "org.apache.iceberg.SerializableTable$SerializableMetadataTable");
    addOptionalClass(classes, "org.apache.iceberg.BaseFile");
    addOptionalClass(classes, "org.apache.iceberg.BaseFile$1");
    addOptionalClass(classes, "org.apache.iceberg.GenericDataFile");
    addOptionalClass(classes, "org.apache.iceberg.GenericDeleteFile");
    addOptionalClass(classes, "org.apache.iceberg.MetricsModes$Counts");
    addOptionalClass(classes, "org.apache.iceberg.MetricsModes$Full");
    addOptionalClass(classes, "org.apache.iceberg.MetricsModes$MetricsMode");
    addOptionalClass(classes, "org.apache.iceberg.MetricsModes$MetricsModeProxy");
    addOptionalClass(classes, "org.apache.iceberg.MetricsModes$None");
    addOptionalClass(classes, "org.apache.iceberg.MetricsModes$ProxySerializableMetricsMode");
    addOptionalClass(classes, "org.apache.iceberg.MetricsModes$Truncate");
    addOptionalClass(classes, "org.apache.iceberg.SerializableByteBufferMap");
    addOptionalClass(classes, "org.apache.iceberg.SerializableByteBufferMap$MapSerializationProxy");
    addOptionalClass(classes, "org.apache.iceberg.SerializableTable$SerializableConfSupplier");
    addOptionalClass(classes, "org.apache.iceberg.SerializableTable$StaticTableOperations");
    addOptionalClass(classes, "org.apache.iceberg.SnapshotRef");
    addOptionalClass(classes, "org.apache.iceberg.SnapshotRefType");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Bucket");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Bucket$BucketByteBuffer");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Bucket$BucketDecimal");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Bucket$BucketInteger");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Bucket$BucketLong");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Bucket$BucketString");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Bucket$BucketUUID");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Days");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Hours");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Identity");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Months");
    addOptionalClass(
        classes, "org.apache.iceberg.transforms.SerializationProxies$DaysTransformProxy");
    addOptionalClass(
        classes, "org.apache.iceberg.transforms.SerializationProxies$HoursTransformProxy");
    addOptionalClass(
        classes, "org.apache.iceberg.transforms.SerializationProxies$IdentityTransformProxy");
    addOptionalClass(
        classes, "org.apache.iceberg.transforms.SerializationProxies$MonthsTransformProxy");
    addOptionalClass(
        classes, "org.apache.iceberg.transforms.SerializationProxies$VoidTransformProxy");
    addOptionalClass(
        classes, "org.apache.iceberg.transforms.SerializationProxies$YearsTransformProxy");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Truncate");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Truncate$TruncateByteBuffer");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Truncate$TruncateDecimal");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Truncate$TruncateInteger");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Truncate$TruncateLong");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Truncate$TruncateString");
    addOptionalClass(classes, "org.apache.iceberg.transforms.UnknownTransform");
    addOptionalClass(classes, "org.apache.iceberg.transforms.VoidTransform");
    addOptionalClass(classes, "org.apache.iceberg.transforms.Years");
    addOptionalClass(classes, "org.apache.iceberg.LocationProviders$DefaultLocationProvider");
    addOptionalClass(classes, "org.apache.iceberg.LocationProviders$ObjectStoreLocationProvider");
    addOptionalClass(classes, "org.apache.iceberg.types.PrimitiveHolder");
    addOptionalClass(classes, "org.apache.iceberg.metrics.DefaultMetricsContext");
    addOptionalClass(classes, "org.apache.iceberg.metrics.MetricsContext$1");
    addOptionalClass(classes, "org.apache.iceberg.hadoop.HadoopMetricsContext");
    addOptionalClass(classes, "org.apache.iceberg.aws.AwsClientFactories$DefaultAwsClientFactory");
    addOptionalClass(classes, "org.apache.iceberg.aws.AssumeRoleAwsClientFactory");
    addOptionalClass(classes, "org.apache.iceberg.aws.AwsClientProperties");
    addOptionalClass(classes, "org.apache.iceberg.aws.AwsProperties");
    addOptionalClass(classes, "org.apache.iceberg.aws.HttpClientProperties");
    addOptionalClass(classes, "org.apache.iceberg.aws.lakeformation.LakeFormationAwsClientFactory");
    addOptionalClass(classes, "org.apache.iceberg.aws.s3.DefaultS3FileIOAwsClientFactory");
    addOptionalClass(classes, "org.apache.iceberg.aws.s3.S3FileIO");
    addOptionalClass(classes, "org.apache.iceberg.aws.s3.S3FileIOProperties");
    addOptionalClass(classes, "software.amazon.awssdk.services.s3.model.ObjectCannedACL");
    addOptionalClass(
        classes, "org.apache.iceberg.aliyun.AliyunClientFactories$DefaultAliyunClientFactory");
    addOptionalClass(classes, "org.apache.iceberg.aliyun.AliyunProperties");
    addOptionalClass(classes, "org.apache.iceberg.aliyun.oss.OSSFileIO");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableAsList$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableBiMap$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableEnumMap$EnumSerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableEnumSet$EnumSerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableList$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableMapEntrySet$EntrySetSerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableMapKeySet$KeySetSerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableMapValues$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableSortedMap$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.ImmutableSortedSet$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.RegularImmutableBiMap$InverseSerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.RegularImmutableMap$KeySet$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.iceberg.relocated.com.google.common.collect.RegularImmutableMap$Values$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableList$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableMap$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableSet$SerializedForm");
    addOptionalClass(
        classes,
        "org.apache.amoro.shade.guava32.com.google.common.collect.ImmutableBiMap$SerializedForm");
    addOptionalClass(classes, "org.apache.amoro.io.BasicTableTrashManager");
    addOptionalClass(classes, "org.apache.amoro.formats.iceberg.IcebergTable$1");
  }

  private static void addOptionalClass(Set<Class<?>> classes, String className) {
    try {
      classes.add(
          Class.forName(className, false, IcebergTaskRecoveryCodecProvider.class.getClassLoader()));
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

  @Override
  public Optional<String> legacyDefaultExecutorFactory(TableFormat format) {
    if (TableFormat.ICEBERG.equals(format)) {
      return Optional.of(IcebergRewriteExecutorFactory.class.getName());
    }
    if (TableFormat.MIXED_ICEBERG.equals(format)) {
      return Optional.of(MixedIcebergRewriteExecutorFactory.class.getName());
    }
    return Optional.empty();
  }

  @Override
  public boolean allowsLegacyMissingFactory(TableFormat format) {
    return TableFormat.ICEBERG.equals(format) || TableFormat.MIXED_ICEBERG.equals(format);
  }
}
