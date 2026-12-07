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

import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.process.StagedTaskDescriptor;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.AbstractOwnableSynchronizer;
import java.util.concurrent.locks.AbstractQueuedSynchronizer;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Immutable recovery codec describing the runtime descriptor, payload, and summary types for a
 * registered optimizing task executor factory, together with its strict exact CWE-502
 * deserialization allowlist.
 */
public final class TaskRecoveryCodec {

  private static final int MAX_JVM_ARRAY_DIMENSIONS = 255;

  private static final Set<Class<?>> STANDARD_JDK_VALUE_CLASSES = buildStandardJdkValueClasses();

  private static Set<Class<?>> buildStandardJdkValueClasses() {
    Set<Class<?>> classes = new LinkedHashSet<>();
    Collections.addAll(
        classes,
        boolean.class,
        byte.class,
        char.class,
        short.class,
        int.class,
        long.class,
        float.class,
        double.class,
        Object.class,
        String.class,
        Number.class,
        Boolean.class,
        Byte.class,
        Character.class,
        Short.class,
        Integer.class,
        Long.class,
        Float.class,
        Double.class,
        Enum.class,
        UUID.class,
        URI.class,
        BigDecimal.class,
        BigInteger.class,
        AtomicBoolean.class,
        AtomicInteger.class,
        AtomicLong.class,
        ArrayList.class,
        LinkedList.class,
        HashMap.class,
        LinkedHashMap.class,
        HashSet.class,
        LinkedHashSet.class,
        ConcurrentHashMap.class,
        ReentrantLock.class,
        AbstractQueuedSynchronizer.class,
        AbstractOwnableSynchronizer.class,
        Collections.emptyList().getClass(),
        Collections.emptyMap().getClass(),
        Collections.emptySet().getClass(),
        Collections.singletonList("").getClass(),
        Collections.singletonMap("", "").getClass(),
        Collections.singleton("").getClass(),
        Collections.unmodifiableList(new ArrayList<>()).getClass(),
        Collections.unmodifiableList(new LinkedList<>()).getClass(),
        Collections.unmodifiableMap(new HashMap<>()).getClass(),
        Collections.unmodifiableSet(new HashSet<>()).getClass(),
        Collections.unmodifiableCollection(new ArrayList<>()).getClass(),
        Arrays.asList("").getClass());
    addOptionalJdkClass(classes, "java.util.concurrent.ConcurrentHashMap$Segment");
    addOptionalJdkClass(classes, "java.util.concurrent.locks.ReentrantLock$Sync");
    addOptionalJdkClass(classes, "java.util.concurrent.locks.ReentrantLock$NonfairSync");
    return Collections.unmodifiableSet(classes);
  }

  private static void addOptionalJdkClass(Set<Class<?>> target, String className) {
    try {
      target.add(Class.forName(className));
    } catch (ClassNotFoundException ignored) {
      // Optional internal JDK class absent on this runtime.
    }
  }

  /**
   * Returns an unmodifiable set of safe, inert JDK primitive, scalar value, and container classes
   * commonly carried inside serialized optimizing task payloads (deliberately excluding dangerous
   * gadget types).
   */
  public static Set<Class<?>> standardJdkValueClasses() {
    return STANDARD_JDK_VALUE_CLASSES;
  }

  private final Class<? extends StagedTaskDescriptor<?, ?, ?>> descriptorClass;
  private final Class<? extends BaseOptimizingInput> inputClass;
  private final Class<?> outputClass;
  private final Class<? extends TaskMetricsSummary> summaryClass;
  private final boolean tolerantReadOnlyOutput;
  private final Set<Class<?>> allowedDeserializationClasses;
  private final Set<String> allowedClassNames;

  private TaskRecoveryCodec(
      Class<? extends StagedTaskDescriptor<?, ?, ?>> descriptorClass,
      Class<? extends BaseOptimizingInput> inputClass,
      Class<?> outputClass,
      Class<? extends TaskMetricsSummary> summaryClass,
      boolean tolerantReadOnlyOutput,
      Set<Class<?>> allowedDeserializationClasses) {
    this.descriptorClass =
        Objects.requireNonNull(descriptorClass, "descriptorClass must not be null");
    this.inputClass = Objects.requireNonNull(inputClass, "inputClass must not be null");
    this.outputClass = Objects.requireNonNull(outputClass, "outputClass must not be null");
    this.summaryClass = Objects.requireNonNull(summaryClass, "summaryClass must not be null");
    this.tolerantReadOnlyOutput = tolerantReadOnlyOutput;

    Set<Class<?>> classes = new LinkedHashSet<>();
    classes.add(descriptorClass);
    classes.add(inputClass);
    classes.add(outputClass);
    classes.add(summaryClass);
    classes.addAll(allowedDeserializationClasses);
    this.allowedDeserializationClasses = Collections.unmodifiableSet(classes);

    Set<String> classNames = new LinkedHashSet<>(classes.size());
    for (Class<?> clazz : classes) {
      classNames.add(clazz.getName());
    }
    this.allowedClassNames = Collections.unmodifiableSet(classNames);
  }

  /** Creates a minimal codec allowing only the four declared task recovery types. */
  public static TaskRecoveryCodec of(
      Class<? extends StagedTaskDescriptor<?, ?, ?>> descriptorClass,
      Class<? extends BaseOptimizingInput> inputClass,
      Class<?> outputClass,
      Class<? extends TaskMetricsSummary> summaryClass) {
    return builder(descriptorClass, inputClass, outputClass, summaryClass).build();
  }

  /** Starts a builder for a {@link TaskRecoveryCodec}. */
  public static Builder builder(
      Class<? extends StagedTaskDescriptor<?, ?, ?>> descriptorClass,
      Class<? extends BaseOptimizingInput> inputClass,
      Class<?> outputClass,
      Class<? extends TaskMetricsSummary> summaryClass) {
    return new Builder(descriptorClass, inputClass, outputClass, summaryClass);
  }

  public Class<? extends StagedTaskDescriptor<?, ?, ?>> descriptorClass() {
    return descriptorClass;
  }

  public Class<? extends BaseOptimizingInput> inputClass() {
    return inputClass;
  }

  public Class<?> outputClass() {
    return outputClass;
  }

  public Class<? extends TaskMetricsSummary> summaryClass() {
    return summaryClass;
  }

  /**
   * Whether corrupted or unavailable task outputs for this executor factory may be tolerated as
   * {@code null} during read-only reconciliation rather than failing row hydration.
   */
  public boolean isTolerantReadOnlyOutput() {
    return tolerantReadOnlyOutput;
  }

  /**
   * Returns all exact classes explicitly permitted during Java deserialization of payloads for this
   * codec (always includes {@code descriptorClass}, {@code inputClass}, {@code outputClass}, and
   * {@code summaryClass}).
   */
  public Set<Class<?>> allowedDeserializationClasses() {
    return allowedDeserializationClasses;
  }

  /**
   * Returns {@code true} if {@code className} is explicitly registered in this codec's exact
   * allowlist, or is a valid JVM array descriptor (object array {@code "[L...;"} or primitive array
   * such as {@code "[B"}) whose element type is in the exact allowlist.
   */
  public boolean isClassAllowed(String className) {
    if (className == null || className.isEmpty()) {
      return false;
    }
    if (allowedClassNames.contains(className)) {
      return true;
    }
    String elementTypeName = unwrapValidArrayElementTypeName(className);
    return elementTypeName != null && allowedClassNames.contains(elementTypeName);
  }

  private static String unwrapValidArrayElementTypeName(String className) {
    int length = className.length();
    int dims = 0;
    while (dims < length && className.charAt(dims) == '[') {
      dims++;
    }
    if (dims == 0 || dims > MAX_JVM_ARRAY_DIMENSIONS || dims == length) {
      return null;
    }
    int remaining = length - dims;
    if (remaining == 1) {
      return primitiveTypeName(className.charAt(dims));
    }
    if (className.charAt(dims) == 'L' && className.charAt(length - 1) == ';' && remaining > 2) {
      String elementName = className.substring(dims + 1, length - 1);
      if (elementName.indexOf('[') >= 0
          || elementName.indexOf(';') >= 0
          || isPrimitiveTypeName(elementName)) {
        return null;
      }
      return elementName;
    }
    return null;
  }

  private static String primitiveTypeName(char descriptor) {
    switch (descriptor) {
      case 'B':
        return byte.class.getName();
      case 'C':
        return char.class.getName();
      case 'D':
        return double.class.getName();
      case 'F':
        return float.class.getName();
      case 'I':
        return int.class.getName();
      case 'J':
        return long.class.getName();
      case 'S':
        return short.class.getName();
      case 'Z':
        return boolean.class.getName();
      default:
        return null;
    }
  }

  private static boolean isPrimitiveTypeName(String name) {
    switch (name) {
      case "boolean":
      case "byte":
      case "char":
      case "short":
      case "int":
      case "long":
      case "float":
      case "double":
      case "void":
        return true;
      default:
        return false;
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (!(o instanceof TaskRecoveryCodec)) {
      return false;
    }
    TaskRecoveryCodec that = (TaskRecoveryCodec) o;
    return tolerantReadOnlyOutput == that.tolerantReadOnlyOutput
        && Objects.equals(descriptorClass, that.descriptorClass)
        && Objects.equals(inputClass, that.inputClass)
        && Objects.equals(outputClass, that.outputClass)
        && Objects.equals(summaryClass, that.summaryClass)
        && Objects.equals(allowedDeserializationClasses, that.allowedDeserializationClasses);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        descriptorClass,
        inputClass,
        outputClass,
        summaryClass,
        tolerantReadOnlyOutput,
        allowedDeserializationClasses);
  }

  @Override
  public String toString() {
    return "TaskRecoveryCodec{"
        + "descriptorClass="
        + descriptorClass.getName()
        + ", inputClass="
        + inputClass.getName()
        + ", outputClass="
        + outputClass.getName()
        + ", summaryClass="
        + summaryClass.getName()
        + ", tolerantReadOnlyOutput="
        + tolerantReadOnlyOutput
        + '}';
  }

  /** Builder for {@link TaskRecoveryCodec}. */
  public static final class Builder {

    private final Class<? extends StagedTaskDescriptor<?, ?, ?>> descriptorClass;
    private final Class<? extends BaseOptimizingInput> inputClass;
    private final Class<?> outputClass;
    private final Class<? extends TaskMetricsSummary> summaryClass;
    private boolean tolerantReadOnlyOutput;
    private final Set<Class<?>> allowedDeserializationClasses = new LinkedHashSet<>();

    private Builder(
        Class<? extends StagedTaskDescriptor<?, ?, ?>> descriptorClass,
        Class<? extends BaseOptimizingInput> inputClass,
        Class<?> outputClass,
        Class<? extends TaskMetricsSummary> summaryClass) {
      this.descriptorClass =
          Objects.requireNonNull(descriptorClass, "descriptorClass must not be null");
      this.inputClass = Objects.requireNonNull(inputClass, "inputClass must not be null");
      this.outputClass = Objects.requireNonNull(outputClass, "outputClass must not be null");
      this.summaryClass = Objects.requireNonNull(summaryClass, "summaryClass must not be null");
    }

    public Builder tolerantReadOnlyOutput(boolean tolerantReadOnlyOutput) {
      this.tolerantReadOnlyOutput = tolerantReadOnlyOutput;
      return this;
    }

    public Builder allowDeserializationClass(Class<?> clazz) {
      this.allowedDeserializationClasses.add(
          Objects.requireNonNull(clazz, "allowed deserialization class must not be null"));
      return this;
    }

    public Builder allowDeserializationClasses(Collection<? extends Class<?>> classes) {
      Objects.requireNonNull(classes, "allowed deserialization classes must not be null");
      for (Class<?> clazz : classes) {
        allowDeserializationClass(clazz);
      }
      return this;
    }

    public TaskRecoveryCodec build() {
      return new TaskRecoveryCodec(
          descriptorClass,
          inputClass,
          outputClass,
          summaryClass,
          tolerantReadOnlyOutput,
          allowedDeserializationClasses);
    }
  }
}
