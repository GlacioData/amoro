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

package org.apache.amoro.formats.lance;

import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.TableActionClass;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.CommonTaskMetricsSummary;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * {@link TaskRecoveryCodecProvider} SPI supplying exact task recovery codecs and CWE-502
 * deserialization allowlists for {@link LanceTable#LANCE_FORMAT}.
 */
public final class LanceTaskRecoveryCodecProvider implements TaskRecoveryCodecProvider {

  private static final Set<TableFormat> SUPPORTED_FORMATS =
      Collections.singleton(LanceTable.LANCE_FORMAT);

  private static final Map<String, TaskRecoveryCodec> CODECS;

  static {
    Set<Class<?>> allowed = new LinkedHashSet<>(TaskRecoveryCodec.standardJdkValueClasses());
    Collections.addAll(
        allowed,
        BaseOptimizingInput.class,
        LanceCompactionTask.class,
        LanceCompactionInput.class,
        LanceCompactionOutput.class,
        CommonTaskMetricsSummary.class,
        TableActionClass.class,
        TableFormat.class);
    TaskRecoveryCodec codec =
        TaskRecoveryCodec.builder(
                LanceCompactionTask.class,
                LanceCompactionInput.class,
                LanceCompactionOutput.class,
                CommonTaskMetricsSummary.class)
            .allowDeserializationClasses(allowed)
            .build();
    CODECS = Collections.singletonMap(LanceCompactionExecutorFactory.class.getName(), codec);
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
