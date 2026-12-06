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

package org.apache.amoro.server.controlplane.envelope;

import org.apache.amoro.TableFormat;

import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Process-local format codes. Codes are stable for the lifetime of the registry. */
public final class FormatCodeRegistry {
  private static final int MAX_FORMATS = 127;

  private final Map<String, Byte> codes = new HashMap<>();
  private final String[] names = new String[MAX_FORMATS + 1];

  public FormatCodeRegistry() {
    TableFormat[] formats = TableFormat.values();
    Arrays.sort(formats, Comparator.comparing(TableFormat::name));
    for (TableFormat format : formats) {
      register(format.name());
    }
    // HUDI has a reserved code even when no Hudi plugin is loaded.
    register("HUDI");
  }

  public synchronized byte register(String name) {
    Objects.requireNonNull(name, "name");
    if (name.isEmpty()) {
      throw new IllegalArgumentException("Format name must not be empty");
    }
    Byte existing = codes.get(name);
    if (existing != null) {
      return existing;
    }
    if (codes.size() == MAX_FORMATS) {
      throw new IllegalStateException("Format code registry is full");
    }
    byte code = (byte) (codes.size() + 1);
    names[code] = name;
    codes.put(name, code);
    return code;
  }

  public synchronized String resolve(byte code) {
    if (code <= 0 || names[code] == null) {
      throw new IllegalArgumentException("Unknown format code " + code);
    }
    return names[code];
  }
}
