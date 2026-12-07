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

package org.apache.amoro.server.persistence;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.amoro.controlplane.spi.TaskRecoveryCodec;
import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.optimizing.BaseOptimizingInput;
import org.apache.amoro.optimizing.TaskMetricsSummary;
import org.apache.amoro.process.StagedTaskDescriptor;
import org.apache.amoro.utils.SerializationUtil;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.Externalizable;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.InvalidClassException;
import java.io.ObjectInput;
import java.io.ObjectInputStream;
import java.io.ObjectOutput;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

public class TestOptimizingPayloadCodecSecurity {
  private static final long MIB = 1024 * 1024;

  @Test
  void rejectsCompressedAndRawPayloadsOverBudget() throws Exception {
    byte[] payload = new byte[2 * (int) MIB];
    byte[] compressed = OptimizingPayloadCodec.encode(payload);
    byte[] raw = SerializationUtil.simpleSerialize(payload).array();
    assertTrue(compressed.length < MIB / 100);
    assertThrows(
        IllegalArgumentException.class, () -> OptimizingPayloadCodec.decode(compressed, MIB));
    assertThrows(IllegalArgumentException.class, () -> OptimizingPayloadCodec.decode(raw, MIB));
    assertArrayEquals(payload, OptimizingPayloadCodec.decode(compressed, raw.length));
  }

  @Test
  void rejectsUnregisteredClassBeforeItsReadHook() {
    ReadHook.invoked.set(false);
    byte[] bytes = OptimizingPayloadCodec.encode(Collections.singletonList(new ReadHook()));
    InvalidClassException failure =
        assertThrows(InvalidClassException.class, () -> OptimizingPayloadCodec.decode(bytes, MIB));
    assertEquals(ReadHook.class.getName(), failure.classname);
    assertFalse(ReadHook.invoked.get());
  }

  @Test
  void rejectsProxyDescriptorsEvenWithAnOpenClassPredicate() {
    Serializable proxy =
        (Serializable)
            Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {Serializable.class},
                new NoopHandler());
    InvalidClassException failure =
        assertThrows(
            InvalidClassException.class,
            () ->
                OptimizingPayloadCodec.decode(
                    OptimizingPayloadCodec.encode(proxy), MIB, name -> true));
    assertTrue(failure.getMessage().contains("Dynamic proxies"));
  }

  @Test
  void rejectsOversizedPrimitiveArrayDescriptorAtTheAllowlistGate() throws Exception {
    String dimensions = String.join("", Collections.nCopies(256, "[")) + "B";
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    try (ObjectOutputStream stream =
        new ObjectOutputStream(buffer) {
          @Override
          protected void writeClassDescriptor(java.io.ObjectStreamClass descriptor)
              throws IOException {
            writeUTF(dimensions);
            writeLong(descriptor.getSerialVersionUID());
            writeByte(SC_SERIALIZABLE);
            writeShort(0);
          }
        }) {
      stream.writeObject(new byte[0]);
    }
    InvalidClassException failure =
        assertThrows(
            InvalidClassException.class,
            () -> OptimizingPayloadCodec.decode(buffer.toByteArray(), MIB, name -> true));
    assertEquals(dimensions, failure.classname);
    assertTrue(failure.getMessage().contains("Array dimensions exceed"));
  }

  private static final class NoopHandler implements InvocationHandler, Serializable {
    private static final long serialVersionUID = 1L;

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) {
      throw new AssertionError("No proxy methods should be invoked");
    }
  }

  @Test
  void registeredClassAndMultidimensionalArraysRoundTrip() throws Exception {
    TaskRecoveryCodecProvider provider = mock(TaskRecoveryCodecProvider.class);
    when(provider.codecsByExecutorFactory())
        .thenReturn(
            Collections.singletonMap(
                "test",
                TaskRecoveryCodec.of(
                    Descriptor.class,
                    BaseOptimizingInput.class,
                    Value.class,
                    TaskMetricsSummary.class)));
    Set<String> names = OptimizingPayloadCodec.registeredNames(Collections.singletonList(provider));
    Value value =
        OptimizingPayloadCodec.decode(
            OptimizingPayloadCodec.encode(new Value(9)), MIB, names::contains);
    assertEquals(9, value.number);
    Value[][] array =
        OptimizingPayloadCodec.decode(
            SerializationUtil.simpleSerialize(new Value[][] {{new Value(12)}}).array(),
            MIB,
            names::contains);
    assertEquals(12, array[0][0].number);
  }

  @Test
  void decodesAStreamLargerThanTheAvailableHeap() throws Exception {
    String java = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
    String classPath =
        String.join(
            File.pathSeparator,
            classPath(getClass()),
            classPath(OptimizingPayloadCodec.class),
            classPath(SerializationUtil.class));
    ProcessBuilder command =
        new ProcessBuilder(java, "-Xmx32m", "-cp", classPath, StreamingValue.class.getName())
            .redirectErrorStream(true);
    // The subprocess uses neither Mockito nor instrumentation.
    command.environment().remove("JAVA_TOOL_OPTIONS");
    Process child = command.start();
    try (BufferedReader output =
        new BufferedReader(new InputStreamReader(child.getInputStream(), StandardCharsets.UTF_8))) {
      assertTrue(child.waitFor(45, TimeUnit.SECONDS), "streaming subprocess timed out");
      assertEquals(0, child.exitValue(), output.lines().collect(Collectors.joining("\n")));
    } finally {
      child.destroyForcibly();
    }
  }

  private static String classPath(Class<?> clazz) throws Exception {
    return Paths.get(clazz.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
  }

  private static final class Value implements Serializable {
    private static final long serialVersionUID = 1L;
    private final int number;

    private Value(int number) {
      this.number = number;
    }
  }

  private static final class ReadHook implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final AtomicBoolean invoked = new AtomicBoolean();

    private void readObject(ObjectInputStream input) throws IOException, ClassNotFoundException {
      invoked.set(true);
      input.defaultReadObject();
    }
  }

  public static final class StreamingValue implements Externalizable {
    private int bytesRead;

    public StreamingValue() {}

    public static void main(String[] args) throws Exception {
      byte[] bytes = OptimizingPayloadCodec.encode(new StreamingValue());
      StreamingValue value =
          OptimizingPayloadCodec.decode(bytes, 60 * MIB, StreamingValue.class.getName()::equals);
      if (value.bytesRead != 48 * MIB) {
        throw new AssertionError("incomplete streaming read");
      }
    }

    @Override
    public void writeExternal(ObjectOutput out) throws IOException {
      byte[] block = new byte[8192];
      for (int i = 0; i < 48 * MIB; i += block.length) {
        out.write(block);
      }
    }

    @Override
    public void readExternal(ObjectInput in) throws IOException {
      byte[] block = new byte[8192];
      for (; bytesRead < 48 * MIB; bytesRead += block.length) {
        in.readFully(block);
      }
    }
  }

  private abstract static class Descriptor
      extends StagedTaskDescriptor<BaseOptimizingInput, Value, TaskMetricsSummary> {}
}
