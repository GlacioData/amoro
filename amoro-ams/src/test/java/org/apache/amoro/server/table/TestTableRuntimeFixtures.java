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

package org.apache.amoro.server.table;

import org.apache.amoro.FormatCatalogFactory;
import org.apache.amoro.TableFormat;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.ServiceLoader;

/**
 * Test helpers for constructing {@link TableFormatSupports} and {@link DefaultTableRuntimeFactory}
 * with custom {@link FormatCatalogFactory} registrations.
 */
public final class TestTableRuntimeFixtures {

  private TestTableRuntimeFixtures() {}

  /** Builds a {@link TableFormatSupports} instance from the supplied {@code factories}. */
  public static TableFormatSupports formatSupportsOf(FormatCatalogFactory... factories) {
    return new TableFormatSupports(
        factories == null ? Collections.emptyList() : Arrays.asList(factories));
  }

  /**
   * Loads SPI {@link FormatCatalogFactory} implementations and appends or overrides by {@link
   * TableFormat} using {@code additional}.
   */
  public static TableFormatSupports formatSupportsWithAdditional(
      FormatCatalogFactory... additional) {
    Map<TableFormat, FormatCatalogFactory> byFormat = new LinkedHashMap<>();
    for (FormatCatalogFactory factory : ServiceLoader.load(FormatCatalogFactory.class)) {
      if (factory != null && factory.format() != null) {
        byFormat.put(factory.format(), factory);
      }
    }
    if (additional != null) {
      for (FormatCatalogFactory factory : additional) {
        if (factory != null && factory.format() != null) {
          byFormat.put(factory.format(), factory);
        }
      }
    }
    return new TableFormatSupports(byFormat.values());
  }

  /**
   * Constructs a {@link DefaultTableRuntimeFactory} backed by SPI catalog factories plus {@code
   * additional}.
   */
  public static DefaultTableRuntimeFactory runtimeFactoryWithAdditional(
      FormatCatalogFactory... additional) {
    return new DefaultTableRuntimeFactory(formatSupportsWithAdditional(additional));
  }
}
