-- Licensed to the Apache Software Foundation (ASF) under one or more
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

-- Apply directly to an existing 1046a6659 AMS database.
-- Execute with autocommit enabled, outside a single transaction block.
-- PostgreSQL CREATE INDEX CONCURRENTLY cannot run inside a transaction block.

-- Add scheduling control-plane persistence.
ALTER TABLE table_runtime
    ADD COLUMN state_version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN shard_epoch BIGINT NOT NULL DEFAULT 0;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_bucket_id ON table_runtime (bucket_id);

CREATE TABLE IF NOT EXISTS bucket_shard_epoch (
    cluster_name   VARCHAR(64)  NOT NULL,
    bucket_id      VARCHAR(16)  NOT NULL,
    owner_node_key VARCHAR(256) DEFAULT NULL,
    shard_epoch    BIGINT       NOT NULL DEFAULT 0,
    updated_at     BIGINT       NOT NULL,
    PRIMARY KEY (cluster_name, bucket_id)
);

ALTER TABLE table_process
    ADD COLUMN state_version BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN action_class VARCHAR(32) DEFAULT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_table_status ON table_process (table_id, status);

ALTER TABLE resource
    ADD COLUMN resource_status VARCHAR(32) NOT NULL DEFAULT 'AUTHENTICATED',
    ADD COLUMN provision_deadline_ts BIGINT DEFAULT NULL;
