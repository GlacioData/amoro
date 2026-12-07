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

package org.apache.amoro.controlplane.spi;

import org.apache.amoro.TableFormat;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Service Provider Interface supplying task recovery codecs and CWE-502 deserialization allowlists
 * for lake-format optimizing tasks.
 *
 * <p>Implementations are registered via {@code
 * META-INF/services/org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider} and discovered
 * through {@link java.util.ServiceLoader}.
 */
public interface TaskRecoveryCodecProvider {

  /** Declares the {@link TableFormat}s supported by this provider. */
  Set<TableFormat> supportedFormats();

  /**
   * Returns a mapping from {@link
   * org.apache.amoro.optimizing.TaskProperties#TASK_EXECUTOR_FACTORY_IMPL} class name to its {@link
   * TaskRecoveryCodec}.
   */
  Map<String, TaskRecoveryCodec> codecsByExecutorFactory();

  /**
   * Returns the fallback executor factory implementation class name for historical task rows
   * persisted before {@code task-executor-factory-impl} was recorded, if applicable for {@code
   * format}.
   */
  default Optional<String> legacyDefaultExecutorFactory(TableFormat format) {
    return Optional.empty();
  }

  /**
   * Declares whether historical persisted task rows for {@code format} are permitted to omit {@code
   * task-executor-factory-impl} during recovery validation.
   */
  default boolean allowsLegacyMissingFactory(TableFormat format) {
    return false;
  }
}
