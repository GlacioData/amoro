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

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import org.apache.amoro.TableFormat;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.CommonTaskMetricsSummary;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.optimizing.TaskProperties;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.server.optimizing.TaskRuntime;
import org.apache.amoro.shade.guava32.com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Type;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;

/**
 * Aggregated SPI registry of {@link TaskRecoveryCodecProvider} implementations used to hydrate,
 * validate, and restore persisted optimizing task descriptors, payloads, and metrics summaries
 * without format-specific branches in {@code amoro-ams}.
 */
public final class TaskRecoveryRegistry {

  private static final Logger LOG = LoggerFactory.getLogger(TaskRecoveryRegistry.class);
  private static final Gson GSON = new Gson();
  private static final Type STRING_STRING_MAP_TYPE =
      TypeToken.getParameterized(Map.class, String.class, String.class).getType();

  private static final TaskRecoveryRegistry INSTANCE =
      new TaskRecoveryRegistry(ServiceLoader.load(TaskRecoveryCodecProvider.class));

  private final Map<String, TaskRecoveryCodec> codecsByFactory;
  private final Map<TableFormat, String> legacyDefaultFactories;
  private final Set<TableFormat> legacyMissingFactoryAllowedFormats;
  private final TaskRecoveryCodec legacyFallbackCodec;
  private final Set<Class<?>> allAllowedDeserializationClasses;

  @VisibleForTesting
  public TaskRecoveryRegistry(Iterable<TaskRecoveryCodecProvider> providers) {
    Map<String, TaskRecoveryCodec> codecs = new LinkedHashMap<>();
    Map<TableFormat, String> defaults = new LinkedHashMap<>();
    Set<TableFormat> missingFactoryFormats = new LinkedHashSet<>();
    Set<Class<?>> allowedClasses = new LinkedHashSet<>();

    for (TaskRecoveryCodecProvider provider : providers) {
      if (provider == null) {
        continue;
      }
      Map<String, TaskRecoveryCodec> providerCodecs = provider.codecsByExecutorFactory();
      if (providerCodecs != null) {
        for (Map.Entry<String, TaskRecoveryCodec> entry : providerCodecs.entrySet()) {
          String factoryImpl =
              Objects.requireNonNull(entry.getKey(), "factoryImpl must not be null");
          TaskRecoveryCodec codec =
              Objects.requireNonNull(entry.getValue(), "codec must not be null");
          TaskRecoveryCodec existing = codecs.putIfAbsent(factoryImpl, codec);
          if (existing != null && !existing.equals(codec)) {
            throw new IllegalStateException(
                "Conflicting TaskRecoveryCodec registration for executor factory "
                    + factoryImpl
                    + ": existing="
                    + existing
                    + ", new="
                    + codec);
          }
          allowedClasses.addAll(codec.allowedDeserializationClasses());
        }
      }

      Set<TableFormat> supportedFormats = provider.supportedFormats();
      if (supportedFormats != null) {
        for (TableFormat format : supportedFormats) {
          if (format == null) {
            continue;
          }
          if (provider.allowsLegacyMissingFactory(format)) {
            missingFactoryFormats.add(format);
          }
          Optional<String> legacyFactory = provider.legacyDefaultExecutorFactory(format);
          if (legacyFactory != null && legacyFactory.isPresent()) {
            String factoryImpl = legacyFactory.get();
            String existingDefault = defaults.putIfAbsent(format, factoryImpl);
            if (existingDefault != null && !existingDefault.equals(factoryImpl)) {
              throw new IllegalStateException(
                  "Conflicting legacyDefaultExecutorFactory for format "
                      + format
                      + ": existing="
                      + existingDefault
                      + ", new="
                      + factoryImpl);
            }
          }
        }
      }
    }

    this.codecsByFactory = Collections.unmodifiableMap(codecs);
    this.legacyDefaultFactories = Collections.unmodifiableMap(defaults);
    this.legacyMissingFactoryAllowedFormats = Collections.unmodifiableSet(missingFactoryFormats);
    this.legacyFallbackCodec =
        resolveUniqueLegacyFallbackCodec(codecs, defaults, missingFactoryFormats);
    this.allAllowedDeserializationClasses = Collections.unmodifiableSet(allowedClasses);
  }

  public static TaskRecoveryRegistry instance() {
    return INSTANCE;
  }

  /** Returns an immutable map of executor factory class name -> {@link TaskRecoveryCodec}. */
  public Map<String, TaskRecoveryCodec> codecsByFactory() {
    return codecsByFactory;
  }

  /** Returns all exact classes explicitly registered across loaded providers' allowlists. */
  public Set<Class<?>> allAllowedDeserializationClasses() {
    return allAllowedDeserializationClasses;
  }

  /** Returns the {@link TaskRecoveryCodec} for {@code factoryImpl}, or empty if unregistered. */
  public Optional<TaskRecoveryCodec> findCodec(String factoryImpl) {
    if (factoryImpl == null || factoryImpl.isEmpty()) {
      return Optional.empty();
    }
    return Optional.ofNullable(codecsByFactory.get(factoryImpl));
  }

  /**
   * Resolves the {@link TaskRecoveryCodec} for {@code factoryImpl}, falling back to the legacy
   * missing-factory codec when {@code factoryImpl} is null or empty.
   */
  public TaskRecoveryCodec resolve(String factoryImpl) {
    return resolve(factoryImpl, null);
  }

  /**
   * Resolves the {@link TaskRecoveryCodec} for {@code factoryImpl} and optional {@code format}
   * context, failing fast when {@code factoryImpl} is unknown or missing on an unsupported format.
   */
  public TaskRecoveryCodec resolve(String factoryImpl, TableFormat tableFormat) {
    if (factoryImpl == null || factoryImpl.isEmpty()) {
      if (tableFormat != null) {
        if (!allowsLegacyMissingFactory(tableFormat)) {
          throw new IllegalArgumentException(
              "Recovered task is missing "
                  + TaskProperties.TASK_EXECUTOR_FACTORY_IMPL
                  + " for table format "
                  + tableFormat);
        }
        String legacyFactory = legacyDefaultFactories.get(tableFormat);
        TaskRecoveryCodec codec = legacyFactory == null ? null : codecsByFactory.get(legacyFactory);
        if (codec != null) {
          return codec;
        }
      }
      if (legacyFallbackCodec != null) {
        return legacyFallbackCodec;
      }
      throw new IllegalArgumentException(
          "No legacy TaskRecoveryCodec registered for blank "
              + TaskProperties.TASK_EXECUTOR_FACTORY_IMPL
              + "; register a TaskRecoveryCodecProvider with allowsLegacyMissingFactory");
    }
    TaskRecoveryCodec codec = codecsByFactory.get(factoryImpl);
    if (codec == null) {
      throw new IllegalArgumentException(
          "Unknown "
              + TaskProperties.TASK_EXECUTOR_FACTORY_IMPL
              + " = "
              + factoryImpl
              + "; register it via a TaskRecoveryCodecProvider SPI implementation");
    }
    return codec;
  }

  /** History accepts normalized {@link CommonTaskMetricsSummary} for unknown historical rows. */
  public Class<? extends TaskMetricsSummary> historySummaryClass(String factoryImpl) {
    if (factoryImpl == null || factoryImpl.isEmpty()) {
      return legacyFallbackCodec != null
          ? legacyFallbackCodec.summaryClass()
          : CommonTaskMetricsSummary.class;
    }
    TaskRecoveryCodec codec = codecsByFactory.get(factoryImpl);
    return codec == null ? CommonTaskMetricsSummary.class : codec.summaryClass();
  }

  /**
   * Resolves the default {@link TaskProperties#TASK_EXECUTOR_FACTORY_IMPL} for legacy pre-refactor
   * task rows belonging to {@code format}, or empty when {@code format} has no legacy default.
   */
  public Optional<String> legacyDefaultExecutorFactory(TableFormat format) {
    if (format == null) {
      LOG.warn(
          "Cannot resolve default {} for legacy task row: table format is null",
          TaskProperties.TASK_EXECUTOR_FACTORY_IMPL);
      return Optional.empty();
    }
    String factoryImpl = legacyDefaultFactories.get(format);
    if (factoryImpl == null) {
      LOG.warn(
          "Skipping default {} injection: table format {} declares no legacy default",
          TaskProperties.TASK_EXECUTOR_FACTORY_IMPL,
          format);
      return Optional.empty();
    }
    return Optional.of(factoryImpl);
  }

  public boolean allowsLegacyMissingFactory(TableFormat tableFormat) {
    if (tableFormat == null) {
      return !legacyMissingFactoryAllowedFormats.isEmpty();
    }
    return legacyMissingFactoryAllowedFormats.contains(tableFormat);
  }

  public Map<String, Class<? extends StagedTaskDescriptor<?, ?, ?>>> descriptorMappings() {
    Map<String, Class<? extends StagedTaskDescriptor<?, ?, ?>>> mappings = new HashMap<>();
    codecsByFactory.forEach(
        (factoryImpl, codec) -> mappings.put(factoryImpl, codec.descriptorClass()));
    return Collections.unmodifiableMap(mappings);
  }

  public static void validateRecoveredTask(
      StagedTaskDescriptor<?, ?, ?> descriptor, BaseOptimizingInput input) {
    instance().validateTask(descriptor, input, null, null);
  }

  public static void validateRecoveredTask(
      StagedTaskDescriptor<?, ?, ?> descriptor,
      BaseOptimizingInput input,
      TableFormat tableFormat) {
    instance().validateTask(descriptor, input, tableFormat, null);
  }

  /**
   * Validates the recovered descriptor, input, output, and summary runtime types, and requires a
   * non-null decoded output when {@code status == TaskRuntime.Status.SUCCESS}.
   */
  public static void validateRecoveredTask(
      StagedTaskDescriptor<?, ?, ?> descriptor,
      BaseOptimizingInput input,
      TableFormat tableFormat,
      TaskRuntime.Status status) {
    instance().validateTask(descriptor, input, tableFormat, status);
  }

  @VisibleForTesting
  public void validateTask(
      StagedTaskDescriptor<?, ?, ?> descriptor,
      BaseOptimizingInput input,
      TableFormat tableFormat,
      TaskRuntime.Status status) {
    if (descriptor == null) {
      throw new IllegalArgumentException("Recovered task descriptor must not be null");
    }
    String factoryImpl = factoryImpl(descriptor.getProperties());
    if ((factoryImpl == null || factoryImpl.isEmpty())
        && !allowsLegacyMissingFactory(tableFormat)) {
      throw new IllegalArgumentException(
          "Recovered task is missing "
              + TaskProperties.TASK_EXECUTOR_FACTORY_IMPL
              + " for table format "
              + tableFormat);
    }
    TaskRecoveryCodec codec = resolve(factoryImpl, tableFormat);
    validateType("descriptor", descriptor, codec.descriptorClass());
    validateType("input", input, codec.inputClass());
    if (status == TaskRuntime.Status.SUCCESS && descriptor.getOutput() == null) {
      throw new IllegalArgumentException(
          "Recovered SUCCESS task is missing output, expected " + codec.outputClass().getName());
    }
    validateType("output", descriptor.getOutput(), codec.outputClass());
    validateType("summary", descriptor.getSummary(), codec.summaryClass());
  }

  public static String readFactoryImpl(ResultSet rs) throws SQLException {
    String raw;
    try {
      raw = rs.getString("properties");
    } catch (SQLException e) {
      return null;
    }
    if (raw == null || raw.isEmpty()) {
      return null;
    }
    Map<String, String> props;
    try {
      props = GSON.fromJson(raw, STRING_STRING_MAP_TYPE);
    } catch (RuntimeException e) {
      return null;
    }
    return factoryImpl(props);
  }

  private static String factoryImpl(Map<String, String> properties) {
    if (properties == null) {
      return null;
    }
    return properties.get(TaskProperties.TASK_EXECUTOR_FACTORY_IMPL);
  }

  private static void validateType(String name, Object value, Class<?> expectedClass) {
    if (value == null || expectedClass.isInstance(value)) {
      return;
    }
    throw new IllegalArgumentException(
        "Recovered task "
            + name
            + " type mismatch, expected "
            + expectedClass.getName()
            + " but got "
            + value.getClass().getName());
  }

  private static TaskRecoveryCodec resolveUniqueLegacyFallbackCodec(
      Map<String, TaskRecoveryCodec> codecs,
      Map<TableFormat, String> defaults,
      Set<TableFormat> missingFactoryFormats) {
    TaskRecoveryCodec fallback = null;
    for (TableFormat format : missingFactoryFormats) {
      String factoryImpl = defaults.get(format);
      if (factoryImpl == null) {
        continue;
      }
      TaskRecoveryCodec candidate = codecs.get(factoryImpl);
      if (candidate == null) {
        continue;
      }
      if (fallback == null) {
        fallback = candidate;
      } else if (!sameCoreTypes(fallback, candidate)) {
        throw new IllegalStateException(
            "Conflicting legacy missing-factory descriptor/summary codecs: "
                + fallback
                + " vs "
                + candidate);
      }
    }
    return fallback;
  }

  private static boolean sameCoreTypes(TaskRecoveryCodec left, TaskRecoveryCodec right) {
    return Objects.equals(left.descriptorClass(), right.descriptorClass())
        && Objects.equals(left.inputClass(), right.inputClass())
        && Objects.equals(left.outputClass(), right.outputClass())
        && Objects.equals(left.summaryClass(), right.summaryClass());
  }
}
