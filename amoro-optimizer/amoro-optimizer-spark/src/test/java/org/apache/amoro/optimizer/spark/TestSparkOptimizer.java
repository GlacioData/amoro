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

package org.apache.amoro.optimizer.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.apache.amoro.optimizer.common.OptimizerConfig;
import org.apache.spark.SparkConf;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;

class TestSparkOptimizer {

  @Test
  void resolveAppNameUsesResourceIdWhenPresent() {
    OptimizerConfig config = config("opt-group", "res-42");

    assertEquals(
        "amoro-spark-optimizer-res-42", SparkOptimizer.resolveAppName(config, "custom-name"));
    assertEquals("amoro-spark-optimizer-res-42", SparkOptimizer.resolveAppName(config, null));
  }

  @Test
  void resolveAppNamePreservesExplicitConfiguredAppNameWhenResourceIdOmitted() {
    OptimizerConfig withoutId = config("opt-group", null);
    OptimizerConfig blankId = config("opt-group", "   ");

    assertEquals(
        "my-custom-spark-opt", SparkOptimizer.resolveAppName(withoutId, "my-custom-spark-opt"));
    assertEquals(
        "my-custom-spark-opt", SparkOptimizer.resolveAppName(blankId, "my-custom-spark-opt"));
  }

  @Test
  void resolveAppNameIgnoresSparkSubmitMainClassDefault() {
    OptimizerConfig withGroup = config("opt-group", null);
    OptimizerConfig withoutGroup = config(null, null);

    assertEquals(
        "amoro-spark-optimizer-opt-group",
        SparkOptimizer.resolveAppName(withGroup, SparkOptimizer.class.getName()));
    assertEquals(
        "amoro-spark-optimizer",
        SparkOptimizer.resolveAppName(withoutGroup, SparkOptimizer.class.getName()));
  }

  @Test
  void resolveAppNameFallsBackWithoutNullWhenConfiguredAppNameMissing() {
    OptimizerConfig withGroup = config("opt-group", null);
    OptimizerConfig withoutGroup = config(null, null);
    OptimizerConfig blankGroup = config("  ", null);

    assertEquals("amoro-spark-optimizer-opt-group", SparkOptimizer.resolveAppName(withGroup, null));
    assertEquals(
        "amoro-spark-optimizer-opt-group", SparkOptimizer.resolveAppName(withGroup, "   "));
    assertEquals("amoro-spark-optimizer", SparkOptimizer.resolveAppName(withoutGroup, null));
    assertEquals("amoro-spark-optimizer", SparkOptimizer.resolveAppName(blankGroup, ""));
    assertEquals("amoro-spark-optimizer", SparkOptimizer.resolveAppName(null, null));
    assertNotEquals("amoro-spark-optimizer-null", SparkOptimizer.resolveAppName(withGroup, null));
    assertNotEquals(
        "amoro-spark-optimizer-null", SparkOptimizer.resolveAppName(withoutGroup, null));
  }

  @Test
  void sparkConfReadsConfiguredAppNameWithoutMaster() {
    String previous = System.getProperty("spark.app.name");
    try {
      System.clearProperty("spark.app.name");
      assertNull(new SparkConf(true).get("spark.app.name", null));

      System.setProperty("spark.app.name", "external-spark-opt");
      assertEquals("external-spark-opt", new SparkConf(true).get("spark.app.name", null));
    } finally {
      if (previous == null) {
        System.clearProperty("spark.app.name");
      } else {
        System.setProperty("spark.app.name", previous);
      }
    }
  }

  @Test
  void buildSparkSessionBuilderWiresResolvedAppNameFromSystemProperty() {
    String previous = System.getProperty("spark.app.name");
    try {
      System.clearProperty("spark.app.name");
      assertEquals(
          "amoro-spark-optimizer-opt-group", createSparkAppName(config("opt-group", null)));

      System.setProperty("spark.app.name", "external-spark-opt");
      assertEquals("external-spark-opt", createSparkAppName(config("opt-group", null)));
      assertEquals(
          "amoro-spark-optimizer-res-42", createSparkAppName(config("opt-group", "res-42")));

      System.setProperty("spark.app.name", SparkOptimizer.class.getName());
      assertEquals(
          "amoro-spark-optimizer-opt-group", createSparkAppName(config("opt-group", null)));
    } finally {
      if (previous == null) {
        System.clearProperty("spark.app.name");
      } else {
        System.setProperty("spark.app.name", previous);
      }
      SparkSession.clearActiveSession();
      SparkSession.clearDefaultSession();
    }
  }

  private static String createSparkAppName(OptimizerConfig config) {
    SparkSession.clearActiveSession();
    SparkSession.clearDefaultSession();
    SparkSession spark =
        SparkOptimizer.buildSparkSessionBuilder(config)
            .master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .getOrCreate();
    try {
      return spark.sparkContext().appName();
    } finally {
      spark.stop();
      SparkSession.clearActiveSession();
      SparkSession.clearDefaultSession();
    }
  }

  private static OptimizerConfig config(String groupName, String resourceId) {
    OptimizerConfig config = new OptimizerConfig();
    config.setGroupName(groupName);
    config.setResourceId(resourceId);
    return config;
  }
}
