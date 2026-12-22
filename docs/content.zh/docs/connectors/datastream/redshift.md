---
title: Redshift
weight: 6
type: docs
aliases:
- /zh/dev/connectors/redshift.html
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

# Amazon Redshift Sink

The Redshift sink writes `RowData` into an existing [Amazon Redshift](https://aws.amazon.com/redshift) table
with exactly-once semantics: rows are staged as gzip text files in Amazon S3 and loaded with `COPY`, one
Redshift transaction per completed checkpoint. See the [SQL connector]({{< ref "docs/connectors/table/redshift" >}})
for how it works, the options and the type mapping.

Dependency
----------

{{< connector_artifact flink-connector-redshift redshift >}}

Usage
-----

```java
RowType rowType = ...; // the row type of the stream (columns in table order)

RedshiftSinkConfig config =
        RedshiftSinkConfig.builder()
                .jdbcUrl("jdbc:redshift://my-cluster.abc123.us-east-1.redshift.amazonaws.com:5439/dev")
                .username("flink")
                .password("...")
                .tableName("public.events")
                .stagingUri("s3://my-bucket/flink-staging")
                .awsRegion("us-east-1")
                .sinkId("events")             // stable across restarts
                // .primaryKey("event_id")    // upsert mode for changelog streams
                .build();

DataStream<RowData> stream = ...;
stream.sinkTo(new RedshiftSink(rowType, config)).uid("redshift-events");
```

Checkpointing must be enabled in streaming mode; data is committed when a checkpoint completes. In batch
mode the data is committed at the end of the input.

IAM authentication (`jdbc:redshift:iam://...`) needs additional jars on the classpath, see
[Authentication]({{< ref "docs/connectors/table/redshift" >}}#authentication).

{{< top >}}
