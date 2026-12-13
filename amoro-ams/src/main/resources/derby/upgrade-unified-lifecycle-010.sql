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

ALTER TABLE table_process ALTER COLUMN external_process_identifier NULL;
CREATE INDEX idx_table_process_id_desc ON table_process (table_id, process_id);
CREATE INDEX idx_table_action_class_process ON table_process (table_id, action_class, process_id);
