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

import static org.apache.amoro.server.persistence.OptimizingPayloadException.FailureReason.CORRUPT_GZIP;
import static org.apache.amoro.server.persistence.OptimizingPayloadException.FailureReason.DESERIALIZATION_FAILED;
import static org.apache.amoro.server.persistence.OptimizingPayloadException.FailureReason.UNKNOWN_FORMAT;

import org.apache.amoro.controlplane.spi.TaskRecoveryCodecProvider;
import org.apache.amoro.server.AmoroManagementConf;
import org.apache.amoro.utils.SerializationUtil;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InvalidClassException;
import java.io.ObjectInputStream;
import java.io.ObjectStreamClass;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/** Codec for optimizing inputs and outputs persisted as database BLOBs. */
public final class OptimizingPayloadCodec {

  private static final int SERIALIZATION_BUFFER_SIZE = 1024;
  private static final int GZIP_MAGIC_FIRST = 0x1f;
  private static final int GZIP_MAGIC_SECOND = 0x8b;
  private static final int JAVA_MAGIC_FIRST = 0xac;
  private static final int JAVA_MAGIC_SECOND = 0xed;
  private static final int JAVA_VERSION_FIRST = 0x00;
  private static final int JAVA_VERSION_SECOND = 0x05;

  private static final AtomicLong DEFAULT_MAX_UNCOMPRESSED_BYTES = new AtomicLong(-1L);

  private OptimizingPayloadCodec() {}

  /** Configures the node-wide default uncompressed payload limit used by decoders and probes. */
  public static void configureDefaultMaxUncompressedBytes(long maxUncompressedBytes) {
    if (maxUncompressedBytes <= 0) {
      throw new IllegalArgumentException("The uncompressed payload limit must be positive");
    }
    DEFAULT_MAX_UNCOMPRESSED_BYTES.set(maxUncompressedBytes);
  }

  public static long defaultMaxUncompressedBytes() {
    long configured = DEFAULT_MAX_UNCOMPRESSED_BYTES.get();
    if (configured > 0) {
      return configured;
    }
    long resolved =
        AmoroManagementConf.SELF_OPTIMIZING_MAX_PAYLOAD_UNCOMPRESSED_BYTES.defaultValue();
    DEFAULT_MAX_UNCOMPRESSED_BYTES.compareAndSet(-1L, resolved);
    return DEFAULT_MAX_UNCOMPRESSED_BYTES.get();
  }

  /**
   * New writes retain the existing Java-serialization plus GZIP wire format. Serialization streams
   * through a bounded buffer into GZIP so the uncompressed byte array never resides in memory as a
   * whole.
   */
  public static byte[] encode(Object value) {
    if (value == null) {
      return null;
    }
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (GZIPOutputStream gzip = new GZIPOutputStream(out);
        BufferedOutputStream buffered = new BufferedOutputStream(gzip, SERIALIZATION_BUFFER_SIZE)) {
      // Batch small object-field writes before compression without retaining the full payload.
      SerializationUtil.simpleSerialize(value, buffered);
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
    return out.toByteArray();
  }

  /**
   * Reads the current GZIP representation and the raw Java representation written before GZIP was
   * introduced. A corrupt GZIP stream never falls back to raw decoding.
   */
  public static <T> T decode(byte[] content) {
    try {
      return decode(content, defaultMaxUncompressedBytes());
    } catch (InvalidClassException e) {
      if (!DefaultAllowlist.HAS_PROVIDERS
          && e.classname != null
          && !e.classname.startsWith("java.")
          && !e.classname.startsWith("javax.")) {
        throw new IllegalStateException("No optimizing recovery codec provider is available", e);
      }
      // Preserve the unchecked error contract of existing persistence converters.
      throw new OptimizingPayloadException(DESERIALIZATION_FAILED, e.getMessage(), e);
    }
  }

  public static <T> T decode(byte[] content, long maxUncompressedBytes)
      throws InvalidClassException {
    return decode(content, maxUncompressedBytes, DefaultAllowlist.NAMES::contains);
  }

  public static <T> T decode(
      byte[] content, long maxUncompressedBytes, Predicate<String> classAllowlist)
      throws InvalidClassException {
    return OptimizingPayloadCodec.<T>decodeMeasured(content, maxUncompressedBytes, classAllowlist)
        .getValue();
  }

  public static <T> DecodedValue<T> decodeMeasured(byte[] content, long maxUncompressedBytes)
      throws InvalidClassException {
    return decodeMeasured(content, maxUncompressedBytes, DefaultAllowlist.NAMES::contains);
  }

  @SuppressWarnings("unchecked")
  public static <T> DecodedValue<T> decodeMeasured(
      byte[] content, long maxUncompressedBytes, Predicate<String> classAllowlist)
      throws InvalidClassException {
    if (maxUncompressedBytes <= 0) {
      throw new IllegalArgumentException("The uncompressed payload limit must be positive");
    }
    Objects.requireNonNull(classAllowlist, "classAllowlist");
    if (content == null) {
      return new DecodedValue<>(null, 0L);
    }
    boolean compressed = isGzip(content);
    if (!compressed && !isJavaSerialization(content)) {
      throw new OptimizingPayloadException(
          UNKNOWN_FORMAT, "Unknown optimizing payload format (" + describe(content) + ")");
    }
    ByteArrayInputStream source = new ByteArrayInputStream(content);
    InputStream stream;
    try {
      stream = compressed ? new GZIPInputStream(source) : source;
    } catch (IOException e) {
      throw new OptimizingPayloadException(CORRUPT_GZIP, describe(content), e);
    }
    try (BoundedCountingInputStream bounded =
            new BoundedCountingInputStream(stream, maxUncompressedBytes, compressed);
        ObjectInputStream objects = new AllowlistObjectInputStream(bounded, classAllowlist)) {
      Object value = objects.readObject();
      // Finish counting the member and validate its trailer even if readObject stopped early.
      byte[] scratch = new byte[8192];
      while (bounded.read(scratch) != -1) {
        // No deserialization of trailing content.
      }
      return new DecodedValue<>((T) value, bounded.count);
    } catch (InvalidClassException e) {
      throw e;
    } catch (GzipReadException e) {
      throw new OptimizingPayloadException(CORRUPT_GZIP, describe(content), e.getCause());
    } catch (IOException | ClassNotFoundException e) {
      throw new OptimizingPayloadException(DESERIALIZATION_FAILED, describe(content), e);
    }
  }

  public static final class DecodedValue<T> {
    private final T value;
    private final long uncompressedBytes;

    private DecodedValue(T value, long uncompressedBytes) {
      this.value = value;
      this.uncompressedBytes = uncompressedBytes;
    }

    public T getValue() {
      return value;
    }

    public long getUncompressedBytes() {
      return uncompressedBytes;
    }
  }

  /** Check the decoded byte budget before constructing the object graph. */
  public static long uncompressedSize(byte[] content) {
    if (content == null) {
      return 0;
    }
    long limit = defaultMaxUncompressedBytes();
    boolean compressed = isGzip(content);
    if (!compressed && !isJavaSerialization(content)) {
      throw new OptimizingPayloadException(UNKNOWN_FORMAT, describe(content));
    }
    try (InputStream bytes = new ByteArrayInputStream(content);
        BoundedCountingInputStream stream =
            new BoundedCountingInputStream(
                compressed ? new GZIPInputStream(bytes) : bytes, limit, compressed)) {
      long size = 0;
      byte[] buffer = new byte[8192];
      int count;
      while ((count = stream.read(buffer)) != -1) {
        size += count;
      }
      return size;
    } catch (IOException failure) {
      throw new OptimizingPayloadException(
          compressed ? CORRUPT_GZIP : DESERIALIZATION_FAILED, describe(content), failure);
    }
  }

  static Set<String> registeredNames(Iterable<TaskRecoveryCodecProvider> providers) {
    Set<String> names = new HashSet<>();
    for (TaskRecoveryCodecProvider provider : providers) {
      provider
          .codecsByExecutorFactory()
          .values()
          .forEach(
              codec ->
                  codec.allowedDeserializationClasses().forEach(type -> names.add(type.getName())));
    }
    return names;
  }

  private static final class DefaultAllowlist {
    private static final Set<String> REGISTERED =
        registeredNames(ServiceLoader.load(TaskRecoveryCodecProvider.class));
    private static final boolean HAS_PROVIDERS = !REGISTERED.isEmpty();
    private static final Set<String> NAMES = create();

    private static Set<String> create() {
      Set<String> names = new HashSet<>(REGISTERED);
      names.addAll(
          Arrays.asList(
              "java.lang.Object",
              "java.lang.String",
              "java.lang.Enum",
              "java.lang.Number",
              "java.lang.Boolean",
              "java.lang.Character",
              "java.lang.Byte",
              "java.lang.Short",
              "java.lang.Integer",
              "java.lang.Long",
              "java.lang.Float",
              "java.lang.Double",
              "java.math.BigInteger",
              "java.math.BigDecimal",
              "java.util.UUID",
              "java.util.Date",
              "java.util.ArrayList",
              "java.util.LinkedList",
              "java.util.HashMap",
              "java.util.LinkedHashMap",
              "java.util.HashSet",
              "java.util.LinkedHashSet",
              "java.util.TreeMap",
              "java.util.TreeSet",
              "java.util.Arrays$ArrayList",
              "java.util.Collections$EmptyList",
              "java.util.Collections$EmptyMap",
              "java.util.Collections$EmptySet",
              "java.util.Collections$SingletonList",
              "java.util.Collections$SingletonMap",
              "java.util.Collections$SingletonSet",
              "java.util.Collections$UnmodifiableCollection",
              "java.util.Collections$UnmodifiableList",
              "java.util.Collections$UnmodifiableRandomAccessList",
              "java.util.Collections$UnmodifiableSet",
              "java.util.Collections$UnmodifiableMap"));
      return names;
    }
  }

  private static final class AllowlistObjectInputStream extends ObjectInputStream {
    private final Predicate<String> allowed;

    private AllowlistObjectInputStream(InputStream stream, Predicate<String> allowed)
        throws IOException {
      super(stream);
      this.allowed = allowed;
    }

    @Override
    protected Class<?> resolveClass(ObjectStreamClass descriptor)
        throws IOException, ClassNotFoundException {
      String name = descriptor.getName();
      int component = 0;
      while (component < name.length() && name.charAt(component) == '[') {
        component++;
      }
      if (component > 255) {
        throw new InvalidClassException(name, "Array dimensions exceed the JVM limit");
      }
      boolean primitiveArray =
          component > 0
              && component + 1 == name.length()
              && "ZBCSIJFD".indexOf(name.charAt(component)) >= 0;
      String element = component == 0 ? name : "";
      if (component > 0
          && component + 2 < name.length()
          && name.charAt(component) == 'L'
          && name.endsWith(";")) {
        element = name.substring(component + 1, name.length() - 1);
      }
      if (!primitiveArray && !allowed.test(name) && (element.isEmpty() || !allowed.test(element))) {
        throw new InvalidClassException(name, "Class is not registered for optimizing payloads");
      }
      return super.resolveClass(descriptor);
    }

    @Override
    protected Class<?> resolveProxyClass(String[] interfaces) throws InvalidClassException {
      throw new InvalidClassException("Dynamic proxies are not supported in optimizing payloads");
    }
  }

  private static final class BoundedCountingInputStream extends InputStream {
    private final InputStream stream;
    private final long limit;
    private final boolean compressed;
    private long count;

    private BoundedCountingInputStream(InputStream stream, long limit, boolean compressed) {
      this.stream = stream;
      this.limit = limit;
      this.compressed = compressed;
    }

    @Override
    public int read() throws IOException {
      int value;
      try {
        value = stream.read();
      } catch (IOException e) {
        throw compressed ? new GzipReadException(e) : e;
      }
      if (value >= 0) {
        account(1);
      }
      return value;
    }

    @Override
    public int read(byte[] bytes, int offset, int length) throws IOException {
      long remaining = limit - count;
      int requested = remaining >= length ? length : (int) remaining + 1;
      int read;
      try {
        read = stream.read(bytes, offset, requested);
      } catch (IOException e) {
        throw compressed ? new GzipReadException(e) : e;
      }
      if (read > 0) {
        account(read);
      }
      return read;
    }

    private void account(int read) {
      if (read > limit - count) {
        throw new PayloadLimitException(limit);
      }
      count += read;
    }

    @Override
    public void close() throws IOException {
      stream.close();
    }
  }

  public static final class PayloadLimitException extends IllegalArgumentException {
    private PayloadLimitException(long limit) {
      super("Optimizing payload exceeds " + limit + " bytes");
    }
  }

  private static final class GzipReadException extends IOException {
    private GzipReadException(IOException cause) {
      super(cause);
    }
  }

  public static String describe(byte[] content) {
    if (content == null) {
      return "length=null, prefix=null";
    }
    StringBuilder prefix = new StringBuilder();
    int prefixLength = Math.min(content.length, 4);
    for (int index = 0; index < prefixLength; index++) {
      if (index > 0) {
        prefix.append(' ');
      }
      int value = content[index] & 0xff;
      if (value < 0x10) {
        prefix.append('0');
      }
      prefix.append(Integer.toHexString(value));
    }
    return "length=" + content.length + ", prefix=" + prefix;
  }

  private static boolean isGzip(byte[] content) {
    return content.length >= 2
        && (content[0] & 0xff) == GZIP_MAGIC_FIRST
        && (content[1] & 0xff) == GZIP_MAGIC_SECOND;
  }

  private static boolean isJavaSerialization(byte[] content) {
    return content.length >= 4
        && (content[0] & 0xff) == JAVA_MAGIC_FIRST
        && (content[1] & 0xff) == JAVA_MAGIC_SECOND
        && (content[2] & 0xff) == JAVA_VERSION_FIRST
        && (content[3] & 0xff) == JAVA_VERSION_SECOND;
  }
}
