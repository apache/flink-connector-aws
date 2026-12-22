---
title: Redshift
weight: 6
type: docs
aliases:
- /zh/dev/table/connectors/redshift.html
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Amazon Redshift SQL Connector

{{< label "Sink: Batch" >}}
{{< label "Sink: Streaming Append & Upsert Mode" >}}

The Redshift connector writes into an existing [Amazon Redshift](https://aws.amazon.com/redshift) table
(provisioned cluster or Serverless) with **exactly-once** semantics. Rows are staged as gzip text files in
Amazon S3 while they arrive and loaded with `COPY`, one Redshift transaction per completed checkpoint.

Dependencies
------------

{{< sql_connector_download_table "redshift" >}}

How to create a Redshift sink table
-----------------------------------

```sql
CREATE TABLE events (
  event_id   BIGINT,
  user_id    STRING,
  event_type STRING,
  event_ts   TIMESTAMP(3),
  properties STRING      -- loaded into a SUPER column as JSON
) WITH (
  'connector'      = 'redshift',
  'jdbc-url'       = 'jdbc:redshift://my-cluster.abc123.us-east-1.redshift.amazonaws.com:5439/dev',
  'username'       = 'flink',
  'password'       = '...',
  'table-name'     = 'public.events',
  's3.staging-uri' = 's3://my-bucket/flink-staging',
  'aws.region'     = 'us-east-1'
);
```

With a `PRIMARY KEY ... NOT ENFORCED` the sink accepts an upsert changelog (`INSERT`, `UPDATE_AFTER`,
`DELETE`) and applies it per checkpoint: the changes are copied into a temporary stage table, the target
rows of the changed keys are deleted and the latest version of every key is inserted, in the same
transaction.

How it works
------------

1. Writers encode rows (pipe-delimited, escaped, NULL as `\001`) and stream them to S3 as gzip files with
   multipart uploads while data arrives.
2. Right before every checkpoint barrier each writer seals its files. A single aggregator collects the
   files of all writers into one committable per checkpoint.
3. After the checkpoint completed, the committer runs **one transaction**: `COPY` from a manifest (for
   upsert also `DELETE ... USING` + `INSERT` of the latest change per key) and inserts the ids of the
   committed batches into a commit-log table (`<schema>.flink_redshift_commit_log_<sink.id>` by default).
4. After a failure, Flink hands the pending committables in again; batches found in the commit log are
   skipped. Data and commit-log rows are committed atomically, so every batch is loaded exactly once.

The commit log table is created automatically. Staged files are deleted after the commit (optional); files
of failed attempts are never committed and can be removed with an S3 lifecycle rule on the staging prefix.

Values Redshift cannot store exactly (NaN, a NUL character in a string, a REAL below the smallest normal
value, ...) are handled by `sink.invalid-record.action`: `FAIL` (default), `SKIP`, or `DLQ` (written
as JSON lines below `<staging-uri>/dlq/`).

Authentication
--------------

- **Amazon S3**: the staged files are written with the credentials configured by the `aws.*` options, as
  for the other AWS connectors. `COPY` reads them with the IAM role given by `iam-role`.
- **Amazon Redshift**: the commit transaction uses the bundled Redshift JDBC driver, either with
  `username` / `password` or with IAM authentication (`jdbc:redshift:iam://...`).

IAM authentication of the Redshift JDBC driver needs the AWS SDK for Java 1.x, which the driver declares
as optional dependencies. They are not part of the connector jars. To use a `jdbc:redshift:iam://` URL, add
`com.amazonaws:aws-java-sdk-core`, `aws-java-sdk-redshift`, `aws-java-sdk-redshiftserverless` and
`aws-java-sdk-sts` with their dependencies to the classpath (for the SQL jar: to Flink's `lib/` directory).
Without them the connection fails with `ClassNotFoundException: com.amazonaws.auth.AWSCredentials`.

Connector Options
-----------------

| Option | Required | Default | Type | Description |
|---|---|---|---|---|
| connector | required | (none) | String | `redshift` |
| jdbc-url | required | (none) | String | Redshift JDBC URL (`jdbc:redshift://...` or `jdbc:redshift:iam://...`). |
| username | optional | (none) | String | Redshift user. |
| password | optional | (none) | String | Redshift password. |
| table-name | required | (none) | String | Target table, optionally schema-qualified. It must exist. |
| s3.staging-uri | required | (none) | String | `s3://bucket/prefix` where files and manifests are staged. |
| aws.region | required | (none) | String | Region of the staging bucket. |
| aws.* | optional | (none) | | AWS client configuration of the S3 client, e.g. `aws.credentials.provider`, `aws.endpoint` (see the AWS connectors' authentication options). |
| iam-role | optional | default | String | IAM role ARN used by `COPY` to read the staged files, or `default` for the default IAM role of the cluster / namespace. |
| sink.id | optional | table-name | String | Stable id of the sink; scopes the idempotency records. Keep it unchanged across restarts. |
| sink.commit-log-table | optional | `<schema>.flink_redshift_commit_log_<sink.id>` | String | Commit-log table. |
| sink.file.max-size | optional | 256mb | MemorySize | Roll staged files after this many uncompressed bytes. |
| sink.file.compression-level | optional | 1 | Integer | gzip level, 1..9. |
| s3.part-size | optional | 16mb | MemorySize | Multipart upload part size. |
| s3.max-inflight-parts | optional | 4 | Integer | Concurrent part uploads per writer subtask. |
| sink.commit.max-retries | optional | 5 | Integer | Retries of a failed commit transaction before the job fails. |
| sink.commit.retry-backoff | optional | 2 s | Duration | Initial backoff between commit retries (exponential). |
| sink.cleanup-staged-files | optional | true | Boolean | Delete staged files after a successful commit. |
| sink.copy.extra-options | optional | (empty) | String | Appended verbatim to the `COPY` command. |
| sink.invalid-record.action | optional | FAIL | Enum | `FAIL`, `SKIP` or `DLQ`. |
| sink.parallelism | optional | (none) | Integer | Parallelism of the writers. |

Checkpointing and latency
-------------------------

Data becomes visible when the transaction of its checkpoint commits, so the end-to-end latency is roughly
half a checkpoint interval plus the commit time on average, and one checkpoint interval plus the commit time
at most. Every sink runs one Redshift transaction per checkpoint; with many concurrent sinks writing into
one cluster, keep the total number of commits per minute (sinks × 60 / interval) within what the cluster
handles, e.g. by using a longer checkpoint interval.

Data Type Mapping
-----------------

| Flink SQL type | Redshift type |
|---|---|
| BOOLEAN | BOOLEAN |
| TINYINT, SMALLINT | SMALLINT |
| INT | INTEGER |
| BIGINT | BIGINT |
| FLOAT | REAL |
| DOUBLE | DOUBLE PRECISION |
| DECIMAL(p, s) | DECIMAL(p, s), p ≤ 38 |
| CHAR, VARCHAR, STRING | CHAR, VARCHAR (or SUPER for JSON) |
| DATE | DATE |
| TIMESTAMP(p), p ≤ 6 | TIMESTAMP |
| TIMESTAMP_LTZ(p), p ≤ 6 | TIMESTAMPTZ |
| BINARY, VARBINARY, BYTES | VARBYTE |

Other types (TIME, ARRAY, MAP, ROW, ...) are rejected when the sink is created; serialize them into a STRING
(e.g. JSON for a SUPER column) first. TIMESTAMP precision above 6 is rejected because Redshift stores
microseconds and the extra digits would be truncated silently.

{{< top >}}
