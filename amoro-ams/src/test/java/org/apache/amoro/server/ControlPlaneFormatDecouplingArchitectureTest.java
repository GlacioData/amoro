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

package org.apache.amoro.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.xbean.asm9.AnnotationVisitor;
import org.apache.xbean.asm9.ClassReader;
import org.apache.xbean.asm9.ClassVisitor;
import org.apache.xbean.asm9.ClassWriter;
import org.apache.xbean.asm9.ConstantDynamic;
import org.apache.xbean.asm9.FieldVisitor;
import org.apache.xbean.asm9.Handle;
import org.apache.xbean.asm9.Label;
import org.apache.xbean.asm9.MethodVisitor;
import org.apache.xbean.asm9.Opcodes;
import org.apache.xbean.asm9.RecordComponentVisitor;
import org.apache.xbean.asm9.Type;
import org.apache.xbean.asm9.TypePath;
import org.apache.xbean.asm9.TypeReference;
import org.apache.xbean.asm9.signature.SignatureReader;
import org.apache.xbean.asm9.signature.SignatureVisitor;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.CodeSource;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.ProtectionDomain;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Deny-by-default ASM bytecode architecture guard verifying that every class under {@code
 * org.apache.amoro.server..} (outside the frozen 20-class P2 whitelist) has zero dependencies on
 * format modules/JARs ({@code amoro-format-*}, {@code amoro-mixed-*}, {@code iceberg-*}, {@code
 * paimon-*}, {@code hudi-*}, {@code hive-*}) regardless of package name (blocking split-package
 * bypasses), and zero direct references to {@code TableFormat.ICEBERG/MIXED_ICEBERG/MIXED_HIVE/
 * PAIMON}.
 */
public class ControlPlaneFormatDecouplingArchitectureTest {

  private static final int ASM_API = Opcodes.ASM9;
  private static final String AMS_SERVER_PREFIX = "org/apache/amoro/server/";
  private static final String TABLE_FORMAT_INTERNAL_NAME = "org/apache/amoro/TableFormat";

  private static final Set<String> FORBIDDEN_TABLE_FORMAT_CONSTANTS =
      Collections.unmodifiableSet(
          new HashSet<>(Arrays.asList("ICEBERG", "MIXED_ICEBERG", "MIXED_HIVE", "PAIMON")));

  /**
   * Independent SHA-256 digests of the frozen canonical 20-class P2 top-level baseline and 2-class
   * nested bytecode baseline (sorted newline-delimited UTF-8 binary class names).
   */
  private static final String CANONICAL_P2_TOP_LEVEL_SHA256 =
      "1b2777c0a711b96edbff112bfb92cc70752f4ce6e9025a6c88956cb80b41e287";

  private static final String CANONICAL_P2_INNER_SHA256 =
      "853796174234cc6f9d0a290b91e02108ae7817331fdde73835ed6bfe0108d014";

  /** Canonical 20 P2 top-level exemption set from contract §4 (strictly shrink-only). */
  private static final Set<String> CANONICAL_20_P2_CLASSES =
      Collections.unmodifiableSet(
          new LinkedHashSet<>(
              Arrays.asList(
                  // 13 REST Catalog & InternalTable classes
                  "org.apache.amoro.server.RestCatalogService",
                  "org.apache.amoro.server.TableManagementService",
                  "org.apache.amoro.server.catalog.CatalogBuilder",
                  "org.apache.amoro.server.catalog.InternalCatalog",
                  "org.apache.amoro.server.catalog.InternalCatalogImpl",
                  "org.apache.amoro.server.table.internal.IcebergInternalTableOperations",
                  "org.apache.amoro.server.table.internal.InternalIcebergCreator",
                  "org.apache.amoro.server.table.internal.InternalIcebergHandler",
                  "org.apache.amoro.server.table.internal.InternalMixedIcebergCreator",
                  "org.apache.amoro.server.table.internal.InternalMixedIcebergHandler",
                  "org.apache.amoro.server.table.internal.MixedIcebergInternalTableStoreOperations",
                  "org.apache.amoro.server.table.internal.InternalTableConstants",
                  "org.apache.amoro.server.utils.InternalTableUtil",
                  // 7 Dashboard Descriptor & Catalog/Hive Controller classes
                  "org.apache.amoro.server.dashboard.MixedAndIcebergTableDescriptor",
                  "org.apache.amoro.server.dashboard.ServerTableDescriptor",
                  "org.apache.amoro.server.dashboard.component.reverser.IcebergTableMetaExtract",
                  "org.apache.amoro.server.dashboard.component.reverser.IcebergTypeToSparkType",
                  "org.apache.amoro.server.dashboard.utils.TableStatCollector",
                  "org.apache.amoro.server.dashboard.controller.TableController",
                  "org.apache.amoro.server.dashboard.controller.CatalogController")));

  /**
   * Minimal frozen set of inner classes produced by compiling {@link #CANONICAL_20_P2_CLASSES} that
   * currently reference format types (strictly shrink-only; blanket {@code $} exemption forbidden).
   */
  private static final Set<String> CANONICAL_P2_INNER_CLASSES =
      Collections.unmodifiableSet(
          new LinkedHashSet<>(
              Arrays.asList(
                  "org.apache.amoro.server.RestCatalogService$IcebergRestErrorCode",
                  "org.apache.amoro.server.dashboard.component.reverser.IcebergTypeToSparkType$1")));

  /**
   * Current P2 top-level exemptions; monotonic shrink-only subset of {@link
   * #CANONICAL_20_P2_CLASSES}. Remove entries here as P2 migrates them out of {@code amoro-ams};
   * never modify {@link #CANONICAL_20_P2_CLASSES} or its SHA-256 baseline.
   */
  private static final Set<String> FROZEN_P2_WHITELIST =
      Collections.unmodifiableSet(new LinkedHashSet<>(CANONICAL_20_P2_CLASSES));

  /**
   * Current P2 inner-class exemptions; monotonic shrink-only subset of {@link
   * #CANONICAL_P2_INNER_CLASSES}.
   */
  private static final Set<String> FROZEN_P2_INNER_WHITELIST =
      Collections.unmodifiableSet(new LinkedHashSet<>(CANONICAL_P2_INNER_CLASSES));

  @Test
  void frozenP2WhitelistIsShrinkOnlyAndExact() {
    assertEquals(
        20,
        CANONICAL_20_P2_CLASSES.size(),
        "Canonical P2 top-level baseline must remain fixed at 20 classes");
    assertEquals(
        CANONICAL_P2_TOP_LEVEL_SHA256,
        canonicalSha256(CANONICAL_20_P2_CLASSES),
        "Canonical P2 top-level baseline SHA-256 tampered or drifted (no additions/swaps permitted)");
    assertEquals(
        2,
        CANONICAL_P2_INNER_CLASSES.size(),
        "Canonical P2 nested baseline must remain fixed at 2 bytecode classes");
    assertEquals(
        CANONICAL_P2_INNER_SHA256,
        canonicalSha256(CANONICAL_P2_INNER_CLASSES),
        "Canonical P2 nested baseline SHA-256 tampered or drifted (no additions/swaps permitted)");
    assertTrue(
        FROZEN_P2_WHITELIST.size() <= 20,
        "Frozen P2 top-level whitelist may never exceed 20 classes, got "
            + FROZEN_P2_WHITELIST.size());
    assertTrue(
        CANONICAL_20_P2_CLASSES.containsAll(FROZEN_P2_WHITELIST),
        "FROZEN_P2_WHITELIST contains non-canonical entry (may only shrink, never add/swap): "
            + FROZEN_P2_WHITELIST);
    assertTrue(
        CANONICAL_P2_INNER_CLASSES.containsAll(FROZEN_P2_INNER_WHITELIST),
        "FROZEN_P2_INNER_WHITELIST contains non-canonical inner class: "
            + FROZEN_P2_INNER_WHITELIST);
    ClassLoader loader = ControlPlaneFormatDecouplingArchitectureTest.class.getClassLoader();
    for (String className : FROZEN_P2_WHITELIST) {
      try {
        Class.forName(className, false, loader);
      } catch (ClassNotFoundException e) {
        throw new AssertionError("Whitelisted P2 class missing: " + className, e);
      }
    }
    for (String innerName : FROZEN_P2_INNER_WHITELIST) {
      int dollar = innerName.indexOf('$');
      assertTrue(dollar > 0, "Expected inner class name with '$': " + innerName);
      String enclosing = innerName.substring(0, dollar);
      assertTrue(
          FROZEN_P2_WHITELIST.contains(enclosing),
          "Inner whitelist entry " + innerName + " must belong to a whitelisted top-level class");
      try {
        Class.forName(innerName, false, loader);
      } catch (ClassNotFoundException e) {
        throw new AssertionError("Whitelisted P2 inner class missing: " + innerName, e);
      }
    }
    assertFalse(
        isWhitelisted("org.apache.amoro.server.RestCatalogService$UnlistedInner"),
        "Unlisted inner classes of P2 classes MUST NOT be exempted by '$' prefix matching");
  }

  private static String canonicalSha256(Set<String> classNames) {
    List<String> sorted = new ArrayList<>(classNames);
    Collections.sort(sorted);
    try {
      MessageDigest digest = MessageDigest.getInstance("SHA-256");
      byte[] hash = digest.digest(String.join("\n", sorted).getBytes(StandardCharsets.UTF_8));
      StringBuilder hex = new StringBuilder(hash.length * 2);
      for (byte b : hash) {
        hex.append(Character.forDigit((b >>> 4) & 0xF, 16));
        hex.append(Character.forDigit(b & 0xF, 16));
      }
      return hex.toString();
    } catch (NoSuchAlgorithmException e) {
      throw new AssertionError("SHA-256 MessageDigest unavailable", e);
    }
  }

  @Test
  void allNonWhitelistedServerClassesHaveZeroFormatCoupling()
      throws IOException, URISyntaxException {
    Path amsClassesRoot = resolveAmsMainClassesDirectory();
    Path serverRoot = amsClassesRoot.resolve(AMS_SERVER_PREFIX);
    assertTrue(
        Files.isDirectory(serverRoot),
        "Expected compiled AMS classes under " + serverRoot.toAbsolutePath());

    List<Path> classFiles;
    try (Stream<Path> walk = Files.walk(serverRoot)) {
      classFiles = new ArrayList<>();
      walk.filter(p -> Files.isRegularFile(p) && p.getFileName().toString().endsWith(".class"))
          .sorted(Comparator.comparing(Path::toString))
          .forEach(classFiles::add);
    }
    assertFalse(classFiles.isEmpty(), "No compiled class files found under " + serverRoot);

    ClassLoader loader = AmoroServiceContainer.class.getClassLoader();
    Map<String, String> codeSourceCache = new HashMap<>();
    List<String> violations = new ArrayList<>();
    int scannedClasses = 0;

    for (Path classFile : classFiles) {
      String relative = amsClassesRoot.relativize(classFile).toString().replace('\\', '/');
      String internalName = relative.substring(0, relative.length() - ".class".length());
      String binaryName = internalName.replace('/', '.');
      if (isWhitelisted(binaryName)) {
        continue;
      }
      scannedClasses++;
      try (InputStream in = Files.newInputStream(classFile)) {
        scanClassBytes(readFully(in), loader, codeSourceCache, violations);
      }
    }

    assertTrue(
        scannedClasses > 100,
        "Expected deny-by-default guard to scan all non-whitelisted server classes, scanned "
            + scannedClasses);
    assertTrue(
        violations.isEmpty(),
        "Found P1 format coupling violations across "
            + scannedClasses
            + " scanned AMS classes:\n  - "
            + String.join("\n  - ", violations));
  }

  @Test
  void scannerDetectsSplitPackageCodeSourceAndForbiddenTableFormatConstants() {
    byte[] icebergSplitClass =
        buildClassReferencingInternalName(
            "org/apache/amoro/server/synthetic/LeakSplitPackage",
            "org/apache/amoro/optimizing/MetricsSummary");
    byte[] tableFormatClass =
        buildClassReferencingTableFormatConstant(
            "org/apache/amoro/server/synthetic/LeakTableFormat", "PAIMON");

    ClassLoader loader = AmoroServiceContainer.class.getClassLoader();
    Map<String, String> cache = new HashMap<>();

    List<String> splitViolations = new ArrayList<>();
    scanClassBytes(icebergSplitClass, loader, cache, splitViolations);
    assertFalse(
        splitViolations.isEmpty(),
        "Scanner must reject split-package classes loaded from amoro-format-* CodeSource");
    assertTrue(
        splitViolations.get(0).contains("org.apache.amoro.optimizing.MetricsSummary"),
        "Violation must identify leaked type: " + splitViolations);

    byte[] missingClassRef =
        buildClassReferencingInternalName(
            "org/apache/amoro/server/synthetic/LeakMissingClass",
            "org/apache/amoro/nonexistent/UnresolvableFormatType");
    byte[] methodTypeAnnotationLeak =
        buildClassWithMethodTypeAnnotation(
            "org/apache/amoro/server/synthetic/LeakMethodTypeAnnotation",
            "org/apache/amoro/optimizing/MetricsSummary");
    byte[] tryCatchAnnotationLeak =
        buildClassWithTryCatchAnnotation(
            "org/apache/amoro/server/synthetic/LeakTryCatchAnnotation",
            "org/apache/amoro/optimizing/MetricsSummary");

    List<String> formatConstantViolations = new ArrayList<>();
    scanClassBytes(tableFormatClass, loader, cache, formatConstantViolations);
    assertFalse(
        formatConstantViolations.isEmpty(),
        "Scanner must reject GETSTATIC references to TableFormat.PAIMON/ICEBERG/MIXED_*");
    assertTrue(
        formatConstantViolations.get(0).contains("TableFormat.PAIMON"),
        "Violation must identify forbidden TableFormat constant: " + formatConstantViolations);

    List<String> missingViolations = new ArrayList<>();
    scanClassBytes(missingClassRef, loader, cache, missingViolations);
    assertFalse(
        missingViolations.isEmpty(),
        "Scanner must fail closed on unresolvable/missing classpath dependencies");

    List<String> methodTypeAnnoViolations = new ArrayList<>();
    scanClassBytes(methodTypeAnnotationLeak, loader, cache, methodTypeAnnoViolations);
    assertFalse(
        methodTypeAnnoViolations.isEmpty(),
        "Scanner must inspect MethodVisitor.visitTypeAnnotation descriptors");

    List<String> tryCatchAnnoViolations = new ArrayList<>();
    scanClassBytes(tryCatchAnnotationLeak, loader, cache, tryCatchAnnoViolations);
    assertFalse(
        tryCatchAnnoViolations.isEmpty(),
        "Scanner must inspect MethodVisitor.visitTryCatchAnnotation descriptors");
  }

  private static boolean isWhitelisted(String binaryName) {
    return FROZEN_P2_WHITELIST.contains(binaryName)
        || FROZEN_P2_INNER_WHITELIST.contains(binaryName);
  }

  private static byte[] readFully(InputStream in) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    byte[] buffer = new byte[8192];
    int read;
    while ((read = in.read(buffer)) != -1) {
      out.write(buffer, 0, read);
    }
    return out.toByteArray();
  }

  private static Path resolveAmsMainClassesDirectory() throws URISyntaxException {
    CodeSource codeSource = AmoroServiceContainer.class.getProtectionDomain().getCodeSource();
    if (codeSource == null || codeSource.getLocation() == null) {
      throw new AssertionError("Cannot resolve CodeSource for AmoroServiceContainer");
    }
    return Paths.get(codeSource.getLocation().toURI());
  }

  private static void scanClassBytes(
      byte[] classBytes,
      ClassLoader loader,
      Map<String, String> codeSourceCache,
      List<String> violations) {
    ClassReader reader = new ClassReader(classBytes);
    Set<String> referencedInternalTypes = new LinkedHashSet<>();
    String[] currentClassHolder = new String[1];

    reader.accept(
        new ClassVisitor(ASM_API) {
          @Override
          public void visit(
              int version,
              int access,
              String name,
              String signature,
              String superName,
              String[] interfaces) {
            currentClassHolder[0] = name.replace('/', '.');
            addInternalName(referencedInternalTypes, superName);
            if (interfaces != null) {
              for (String iface : interfaces) {
                addInternalName(referencedInternalTypes, iface);
              }
            }
            addSignatureTypes(referencedInternalTypes, signature);
          }

          @Override
          public AnnotationVisitor visitAnnotation(String descriptor, boolean visible) {
            addDescriptorTypes(referencedInternalTypes, descriptor);
            return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
          }

          @Override
          public AnnotationVisitor visitTypeAnnotation(
              int typeRef, TypePath typePath, String descriptor, boolean visible) {
            addDescriptorTypes(referencedInternalTypes, descriptor);
            return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
          }

          @Override
          public RecordComponentVisitor visitRecordComponent(
              String name, String descriptor, String signature) {
            addDescriptorTypes(referencedInternalTypes, descriptor);
            addSignatureTypes(referencedInternalTypes, signature);
            return new RecordComponentVisitor(ASM_API) {
              @Override
              public AnnotationVisitor visitAnnotation(String desc, boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }

              @Override
              public AnnotationVisitor visitTypeAnnotation(
                  int typeRef, TypePath typePath, String desc, boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }
            };
          }

          @Override
          public FieldVisitor visitField(
              int access, String name, String descriptor, String signature, Object value) {
            addDescriptorTypes(referencedInternalTypes, descriptor);
            addSignatureTypes(referencedInternalTypes, signature);
            return new FieldVisitor(ASM_API) {
              @Override
              public AnnotationVisitor visitAnnotation(String desc, boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }

              @Override
              public AnnotationVisitor visitTypeAnnotation(
                  int typeRef, TypePath typePath, String desc, boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }
            };
          }

          @Override
          public MethodVisitor visitMethod(
              int access, String name, String descriptor, String signature, String[] exceptions) {
            addDescriptorTypes(referencedInternalTypes, descriptor);
            addSignatureTypes(referencedInternalTypes, signature);
            if (exceptions != null) {
              for (String ex : exceptions) {
                addInternalName(referencedInternalTypes, ex);
              }
            }
            return new MethodVisitor(ASM_API) {
              @Override
              public AnnotationVisitor visitAnnotation(String desc, boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }

              @Override
              public AnnotationVisitor visitAnnotationDefault() {
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }

              @Override
              public AnnotationVisitor visitParameterAnnotation(
                  int parameter, String desc, boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }

              @Override
              public AnnotationVisitor visitTypeAnnotation(
                  int typeRef, TypePath typePath, String desc, boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }

              @Override
              public AnnotationVisitor visitInsnAnnotation(
                  int typeRef, TypePath typePath, String desc, boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }

              @Override
              public AnnotationVisitor visitTryCatchAnnotation(
                  int typeRef, TypePath typePath, String desc, boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }

              @Override
              public AnnotationVisitor visitLocalVariableAnnotation(
                  int typeRef,
                  TypePath typePath,
                  Label[] start,
                  Label[] end,
                  int[] index,
                  String desc,
                  boolean visible) {
                addDescriptorTypes(referencedInternalTypes, desc);
                return new TypeCollectingAnnotationVisitor(referencedInternalTypes);
              }

              @Override
              public void visitFieldInsn(int opcode, String owner, String fieldName, String desc) {
                addInternalName(referencedInternalTypes, owner);
                addDescriptorTypes(referencedInternalTypes, desc);
                if (opcode == Opcodes.GETSTATIC
                    && TABLE_FORMAT_INTERNAL_NAME.equals(owner)
                    && FORBIDDEN_TABLE_FORMAT_CONSTANTS.contains(fieldName)) {
                  violations.add(
                      currentClassHolder[0]
                          + "."
                          + name
                          + "() references forbidden constant TableFormat."
                          + fieldName);
                }
              }

              @Override
              public void visitMethodInsn(
                  int opcode, String owner, String methodName, String desc, boolean isInterface) {
                addInternalName(referencedInternalTypes, owner);
                addDescriptorTypes(referencedInternalTypes, desc);
              }

              @Override
              public void visitInvokeDynamicInsn(
                  String invokedName, String desc, Handle bsm, Object... bsmArgs) {
                addDescriptorTypes(referencedInternalTypes, desc);
                if (bsm != null) {
                  addInternalName(referencedInternalTypes, bsm.getOwner());
                  addDescriptorTypes(referencedInternalTypes, bsm.getDesc());
                }
                if (bsmArgs != null) {
                  for (Object arg : bsmArgs) {
                    collectConstantPoolValue(referencedInternalTypes, arg);
                  }
                }
              }

              @Override
              public void visitTypeInsn(int opcode, String type) {
                if (type != null && type.startsWith("[")) {
                  addDescriptorTypes(referencedInternalTypes, type);
                } else {
                  addInternalName(referencedInternalTypes, type);
                }
              }

              @Override
              public void visitMultiANewArrayInsn(String desc, int numDimensions) {
                addDescriptorTypes(referencedInternalTypes, desc);
              }

              @Override
              public void visitLdcInsn(Object value) {
                collectConstantPoolValue(referencedInternalTypes, value);
              }

              @Override
              public void visitTryCatchBlock(Label start, Label end, Label handler, String type) {
                addInternalName(referencedInternalTypes, type);
              }

              @Override
              public void visitLocalVariable(
                  String varName, String desc, String varSig, Label start, Label end, int index) {
                addDescriptorTypes(referencedInternalTypes, desc);
                addSignatureTypes(referencedInternalTypes, varSig);
              }
            };
          }
        },
        0);

    String className = currentClassHolder[0];
    for (String internalType : referencedInternalTypes) {
      String forbiddenSource = resolveForbiddenCodeSource(internalType, loader, codeSourceCache);
      if (forbiddenSource != null) {
        violations.add(
            className
                + " depends on "
                + internalType.replace('/', '.')
                + " from forbidden/unverified CodeSource ["
                + forbiddenSource
                + "]");
      }
    }
  }

  private static String resolveForbiddenCodeSource(
      String internalName, ClassLoader loader, Map<String, String> cache) {
    String cached = cache.get(internalName);
    if (cached != null) {
      return cached.isEmpty() ? null : cached;
    }
    String binaryName = internalName.replace('/', '.');
    String result = "";
    try {
      Class<?> loaded = Class.forName(binaryName, false, loader);
      ClassLoader ownerLoader = loaded.getClassLoader();
      if (ownerLoader != null) {
        ProtectionDomain domain = loaded.getProtectionDomain();
        CodeSource codeSource = domain == null ? null : domain.getCodeSource();
        URL location = codeSource == null ? null : codeSource.getLocation();
        if (location == null) {
          result = "missing-codesource:" + ownerLoader.getClass().getName();
        } else if (isForbiddenLocation(location)) {
          result = location.toString();
        }
      }
    } catch (ClassNotFoundException | LinkageError e) {
      result = "unresolvable:" + e.getClass().getSimpleName();
    }
    cache.put(internalName, result);
    return result.isEmpty() ? null : result;
  }

  private static void collectConstantPoolValue(Set<String> target, Object value) {
    if (value instanceof Type) {
      addAsmType(target, (Type) value);
    } else if (value instanceof Handle) {
      Handle handle = (Handle) value;
      addInternalName(target, handle.getOwner());
      addDescriptorTypes(target, handle.getDesc());
    } else if (value instanceof ConstantDynamic) {
      ConstantDynamic condy = (ConstantDynamic) value;
      addDescriptorTypes(target, condy.getDescriptor());
      Handle bsm = condy.getBootstrapMethod();
      if (bsm != null) {
        addInternalName(target, bsm.getOwner());
        addDescriptorTypes(target, bsm.getDesc());
      }
      int argCount = condy.getBootstrapMethodArgumentCount();
      for (int i = 0; i < argCount; i++) {
        collectConstantPoolValue(target, condy.getBootstrapMethodArgument(i));
      }
    }
  }

  private static boolean isForbiddenLocation(URL location) {
    String path = location.getPath().toLowerCase(Locale.ROOT).replace('\\', '/');
    if (path.endsWith(".jar")) {
      int slash = path.lastIndexOf('/');
      String fileName = slash >= 0 ? path.substring(slash + 1) : path;
      return fileName.startsWith("amoro-format-")
          || fileName.startsWith("amoro-mixed-")
          || fileName.startsWith("iceberg-")
          || fileName.startsWith("paimon-")
          || fileName.startsWith("hudi-")
          || fileName.startsWith("hive-");
    }
    return path.contains("/amoro-format-") || path.contains("/amoro-mixed-");
  }

  private static boolean isJdkOrPrimitives(String internalName) {
    return internalName.startsWith("java/")
        || internalName.startsWith("javax/")
        || internalName.startsWith("sun/")
        || internalName.startsWith("com/sun/")
        || internalName.startsWith("jdk/")
        || internalName.startsWith("org/w3c/")
        || internalName.startsWith("org/xml/")
        || internalName.startsWith("org/ietf/");
  }

  private static void addInternalName(Set<String> target, String internalName) {
    if (internalName == null || internalName.isEmpty()) {
      return;
    }
    if (internalName.startsWith("[")) {
      addDescriptorTypes(target, internalName);
    } else {
      target.add(internalName);
    }
  }

  private static void addDescriptorTypes(Set<String> target, String descriptor) {
    if (descriptor == null || descriptor.isEmpty()) {
      return;
    }
    if (descriptor.startsWith("(")) {
      Type methodType = Type.getMethodType(descriptor);
      addAsmType(target, methodType.getReturnType());
      for (Type arg : methodType.getArgumentTypes()) {
        addAsmType(target, arg);
      }
    } else {
      addAsmType(target, Type.getType(descriptor));
    }
  }

  private static void addAsmType(Set<String> target, Type type) {
    if (type == null) {
      return;
    }
    Type resolved = type.getSort() == Type.ARRAY ? type.getElementType() : type;
    if (resolved.getSort() == Type.OBJECT) {
      target.add(resolved.getInternalName());
    } else if (resolved.getSort() == Type.METHOD) {
      addAsmType(target, resolved.getReturnType());
      for (Type arg : resolved.getArgumentTypes()) {
        addAsmType(target, arg);
      }
    }
  }

  private static void addSignatureTypes(Set<String> target, String signature) {
    if (signature == null || signature.isEmpty()) {
      return;
    }
    new SignatureReader(signature)
        .accept(
            new SignatureVisitor(ASM_API) {
              @Override
              public void visitClassType(String name) {
                addInternalName(target, name);
              }
            });
  }

  private static byte[] buildClassReferencingInternalName(
      String ownerInternalName, String referencedInternalName) {
    ClassWriter cw = new ClassWriter(0);
    cw.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC, ownerInternalName, null, "java/lang/Object", null);
    cw.visitField(Opcodes.ACC_PRIVATE, "leaked", "L" + referencedInternalName + ";", null, null)
        .visitEnd();
    cw.visitEnd();
    return cw.toByteArray();
  }

  private static byte[] buildClassReferencingTableFormatConstant(
      String ownerInternalName, String constantName) {
    ClassWriter cw = new ClassWriter(ClassWriter.COMPUTE_MAXS);
    cw.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC, ownerInternalName, null, "java/lang/Object", null);
    MethodVisitor mv =
        cw.visitMethod(
            Opcodes.ACC_PUBLIC | Opcodes.ACC_STATIC,
            "leak",
            "()L" + TABLE_FORMAT_INTERNAL_NAME + ";",
            null,
            null);
    mv.visitCode();
    mv.visitFieldInsn(
        Opcodes.GETSTATIC,
        TABLE_FORMAT_INTERNAL_NAME,
        constantName,
        "L" + TABLE_FORMAT_INTERNAL_NAME + ";");
    mv.visitInsn(Opcodes.ARETURN);
    mv.visitMaxs(1, 0);
    mv.visitEnd();
    cw.visitEnd();
    return cw.toByteArray();
  }

  private static byte[] buildClassWithMethodTypeAnnotation(
      String ownerInternalName, String leakedInternalName) {
    ClassWriter cw = new ClassWriter(0);
    cw.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC, ownerInternalName, null, "java/lang/Object", null);
    MethodVisitor mv = cw.visitMethod(Opcodes.ACC_PUBLIC, "leakedMethod", "()V", null, null);
    AnnotationVisitor av =
        mv.visitTypeAnnotation(
            TypeReference.newTypeReference(TypeReference.METHOD_RETURN).getValue(),
            null,
            "L" + leakedInternalName + ";",
            true);
    av.visitEnd();
    mv.visitCode();
    mv.visitInsn(Opcodes.RETURN);
    mv.visitMaxs(0, 1);
    mv.visitEnd();
    cw.visitEnd();
    return cw.toByteArray();
  }

  private static byte[] buildClassWithTryCatchAnnotation(
      String ownerInternalName, String leakedInternalName) {
    ClassWriter cw = new ClassWriter(0);
    cw.visit(Opcodes.V1_8, Opcodes.ACC_PUBLIC, ownerInternalName, null, "java/lang/Object", null);
    MethodVisitor mv = cw.visitMethod(Opcodes.ACC_PUBLIC, "leakedTryCatch", "()V", null, null);
    mv.visitCode();
    Label start = new Label();
    Label end = new Label();
    Label handler = new Label();
    Label after = new Label();
    mv.visitLabel(start);
    mv.visitInsn(Opcodes.NOP);
    mv.visitLabel(end);
    mv.visitJumpInsn(Opcodes.GOTO, after);
    mv.visitLabel(handler);
    mv.visitInsn(Opcodes.POP);
    mv.visitLabel(after);
    mv.visitInsn(Opcodes.RETURN);
    mv.visitTryCatchBlock(start, end, handler, "java/lang/Exception");
    AnnotationVisitor av =
        mv.visitTryCatchAnnotation(
            TypeReference.newTryCatchReference(0).getValue(),
            null,
            "L" + leakedInternalName + ";",
            true);
    av.visitEnd();
    mv.visitMaxs(1, 1);
    mv.visitEnd();
    cw.visitEnd();
    return cw.toByteArray();
  }

  private static final class TypeCollectingAnnotationVisitor extends AnnotationVisitor {
    private final Set<String> target;

    private TypeCollectingAnnotationVisitor(Set<String> target) {
      super(ASM_API);
      this.target = target;
    }

    @Override
    public void visit(String name, Object value) {
      if (value instanceof Type) {
        addAsmType(target, (Type) value);
      }
    }

    @Override
    public void visitEnum(String name, String desc, String value) {
      addDescriptorTypes(target, desc);
    }

    @Override
    public AnnotationVisitor visitAnnotation(String name, String desc) {
      addDescriptorTypes(target, desc);
      return this;
    }

    @Override
    public AnnotationVisitor visitArray(String name) {
      return this;
    }
  }
}
