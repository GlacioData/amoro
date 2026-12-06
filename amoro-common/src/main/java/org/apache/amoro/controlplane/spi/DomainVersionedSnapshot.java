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

import org.apache.amoro.TableSnapshot;

import java.util.Map;

/**
 * Optional {@link TableSnapshot} extension for multi-domain lakehouse formats (such as Mixed-Format
 * {@code base}/{@code change} stores) that expose structured per-domain snapshot identifiers
 * directly to {@link TableVersionStamp}.
 */
public interface DomainVersionedSnapshot extends TableSnapshot {

  /**
   * Returns exact non-negative per-domain snapshot/version identifiers keyed by domain name (such
   * as {@link TableVersionStamp#BASE_DOMAIN} and {@link TableVersionStamp#CHANGE_DOMAIN}).
   */
  Map<String, Long> domainVersions();
}
