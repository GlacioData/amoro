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

package org.apache.amoro.hive.controlplane;

import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.formats.iceberg.controlplane.IcebergTaskRecoveryCodecProvider;
import org.apache.amoro.hive.CachedHiveClientPool;
import org.apache.amoro.hive.HMSClientPool;
import org.apache.amoro.hive.optimizing.MixedHiveRewriteExecutorFactory;
import org.apache.amoro.hive.table.KeyedHiveTable;
import org.apache.amoro.hive.table.SupportHive;
import org.apache.amoro.hive.table.UnkeyedHiveTable;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * {@link TaskRecoveryCodecProvider} SPI supplying recovery codecs and CWE-502 deserialization
 * allowlists for {@link TableFormat#MIXED_HIVE}.
 */
public final class MixedHiveTaskRecoveryCodecProvider implements TaskRecoveryCodecProvider {

  private static final Set<TableFormat> SUPPORTED_FORMATS =
      Collections.singleton(TableFormat.MIXED_HIVE);

  private static final Map<String, TaskRecoveryCodec> CODECS =
      Collections.singletonMap(
          MixedHiveRewriteExecutorFactory.class.getName(),
          IcebergTaskRecoveryCodecProvider.createRewriteCodec(
              Arrays.asList(
                  UnkeyedHiveTable.class,
                  KeyedHiveTable.class,
                  KeyedHiveTable.HiveBaseInternalTable.class,
                  KeyedHiveTable.HiveChangeInternalTable.class,
                  SupportHive.class,
                  HMSClientPool.class,
                  CachedHiveClientPool.class)));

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
    if (TableFormat.MIXED_HIVE.equals(format)) {
      return Optional.of(MixedHiveRewriteExecutorFactory.class.getName());
    }
    return Optional.empty();
  }

  @Override
  public boolean allowsLegacyMissingFactory(TableFormat format) {
    return TableFormat.MIXED_HIVE.equals(format);
  }
}
