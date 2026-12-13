-- Licensed to the Apache Software Foundation (ASF) under one
-- contributor license agreements.  See the NOTICE file distributed with
-- this work for additional information regarding copyright ownership.
-- The ASF licenses this file to You under the Apache License, Version 2.0
-- (the "License"); you may not use this file except in compliance with
-- the License.  You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Apply directly to an existing 009 control-plane AMS database.
-- Execute with autocommit enabled, outside a single transaction block.
-- PostgreSQL CREATE INDEX CONCURRENTLY cannot run inside a transaction block.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_table_process_id_desc
    ON table_process (table_id, process_id DESC);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_table_optimizing_history
    ON table_process (table_id, process_id DESC)
    WHERE action_class IN ('REWRITE_DATA', 'BUILD_INDEX')
       OR (action_class IS NULL
           AND UPPER(process_type) IN (
               'MINOR', 'MAJOR', 'FULL', 'REWRITE',
               'REWRITE_DATA', 'REWRITE-DATA',
               'BUILD_INDEX', 'BUILD-INDEX'));
