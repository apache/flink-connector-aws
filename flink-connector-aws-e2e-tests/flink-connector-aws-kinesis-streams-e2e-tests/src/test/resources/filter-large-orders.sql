--/*
-- * Licensed to the Apache Software Foundation (ASF) under one
-- * or more contributor license agreements.  See the NOTICE file
-- * distributed with this work for additional information
-- * regarding copyright ownership.  The ASF licenses this file
-- * to you under the Apache License, Version 2.0 (the
-- * "License"); you may not use this file except in compliance
-- * with the License.  You may obtain a copy of the License at
-- *
-- *     http://www.apache.org/licenses/LICENSE-2.0
-- *
-- * Unless required by applicable law or agreed to in writing, software
-- * distributed under the License is distributed on an "AS IS" BASIS,
-- * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- * See the License for the specific language governing permissions and
-- * limitations under the License.
-- */

CREATE TABLE orders
(
    `code`            STRING,
    `arrival_time`    TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
    `quantity`        BIGINT,
    `sequence_number` VARCHAR(128) NOT NULL METADATA FROM 'sequence-number' VIRTUAL,
    `shard_id`        VARCHAR(128) NOT NULL METADATA FROM 'shard-id' VIRTUAL
) WITH (
      'connector' = 'kinesis',
      'stream.arn' = 'arn:aws:kinesis:ap-southeast-1:000000000000:stream/orders',
      'aws.region' = 'us-east-1',
      'aws.endpoint' = 'http://localstack:4566',
      'aws.credentials.provider' = 'BASIC',
      'aws.credentials.basic.accesskeyid' = 'access key',
      'aws.credentials.basic.secretkey' = 'secret key',
      'source.init.position' = 'TRIM_HORIZON',
      'source.shard.discovery.interval' = '1000ms',
      'aws.trust.all.certificates' = 'true',
      'format' = 'json'
      );

CREATE TABLE large_orders
(
    `code`            STRING,
    `quantity`        BIGINT,
    `shard_id`        STRING,
    `sequence_number` STRING,
    `arrival_time`    TIMESTAMP_LTZ(3)
) WITH (
      'connector' = 'kinesis',
      'stream.arn' = 'arn:aws:kinesis:ap-southeast-1:000000000000:stream/large_orders',
      'aws.region' = 'us-east-1',
      'aws.endpoint' = 'http://localstack:4566',
      'aws.credentials.provider' = 'BASIC',
      'aws.credentials.basic.accesskeyid' = 'access key',
      'aws.credentials.basic.secretkey' = 'secret key',
      'aws.trust.all.certificates' = 'true',
      'aws.http.protocol.version' = 'HTTP1_1',
      'sink.batch.max-size' = '1',
      'format' = 'json',
      'json.timestamp-format.standard' = 'ISO-8601'
      );

INSERT INTO large_orders
SELECT code, quantity, shard_id, sequence_number, arrival_time
FROM orders
WHERE quantity > 10;
