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

package org.apache.amoro.formats.paimon.process;

import org.apache.amoro.TableRuntime;
import org.apache.amoro.process.ExecuteEngine;
import org.apache.amoro.process.HttpRemoteSparkStandAloneSubmit;
import org.apache.amoro.process.TableProcess;

import java.util.HashMap;
import java.util.Map;

/**
 * Shared base for Paimon maintenance processes executed via Spark SQL submitted over {@link
 * HttpRemoteSparkStandAloneSubmit}.
 */
public abstract class AbstractPaimonRemoteSparkProcess extends TableProcess {

  private static final String DEFAULT_EXECUTION_USER = "sljdp";

  protected final int sparkVersion;

  protected AbstractPaimonRemoteSparkProcess(
      TableRuntime tableRuntime, ExecuteEngine engine, int sparkVersion) {
    super(tableRuntime, engine);
    this.sparkVersion = sparkVersion;
  }

  protected Map<String, String> buildSparkProcessParameters(String sql) {
    String executeUser = getExecutionUser();
    Map<String, String> params = new HashMap<>();
    params.put("hql", sql);
    params.put("curUser", executeUser);
    params.put("logUser", executeUser);
    params.put("group", executeUser);
    params.put("userId", "470");
    params.put("sparkVersion", String.valueOf(sparkVersion));
    params.put("sourceTag", "AMORO");
    params.put(
        "conf",
        "{\"sparkVersion\":\"" + sparkVersion + "\",\"spark.custom.paimon.version\":\"1.3\"}");
    return params;
  }

  protected String getExecutionUser() {
    if (executeEngine instanceof HttpRemoteSparkStandAloneSubmit) {
      return ((HttpRemoteSparkStandAloneSubmit) executeEngine).configuredExecuteUser();
    }
    return DEFAULT_EXECUTION_USER;
  }
}
