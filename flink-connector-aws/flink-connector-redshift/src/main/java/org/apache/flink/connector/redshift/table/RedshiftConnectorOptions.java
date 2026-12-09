/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.redshift.table;

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.connector.redshift.sink.InvalidRecordAction;

import java.time.Duration;
import java.util.Map;

/** Options of the {@code redshift} table connector. */
@PublicEvolving
public final class RedshiftConnectorOptions {
    private RedshiftConnectorOptions() {}

    public static final ConfigOption<String> JDBC_URL =
            ConfigOptions.key("jdbc-url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Redshift JDBC URL (jdbc:redshift://... or jdbc:redshift:iam://...).");

    public static final ConfigOption<String> USERNAME =
            ConfigOptions.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Redshift user.");

    public static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Redshift password.");

    public static final ConfigOption<String> TABLE_NAME =
            ConfigOptions.key("table-name")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Target table, optionally schema-qualified. It must exist.");

    public static final ConfigOption<String> STAGING_URI =
            ConfigOptions.key("s3.staging-uri")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "s3://bucket/prefix where files and manifests are staged before COPY.");

    public static final ConfigOption<String> AWS_REGION =
            ConfigOptions.key("aws.region")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("AWS region of the staging bucket.");

    public static final ConfigOption<Map<String, String>> AWS_CONFIG_PROPERTIES =
            ConfigOptions.key("aws")
                    .mapType()
                    .noDefaultValue()
                    .withDescription(
                            "AWS client configuration (aws.credentials.provider, aws.endpoint, ...).");

    public static final ConfigOption<MemorySize> S3_PART_SIZE =
            ConfigOptions.key("s3.part-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("16mb"))
                    .withDescription("Multipart upload part size.");

    public static final ConfigOption<Integer> S3_MAX_INFLIGHT_PARTS =
            ConfigOptions.key("s3.max-inflight-parts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Concurrent part uploads per writer subtask.");

    public static final ConfigOption<String> IAM_ROLE =
            ConfigOptions.key("iam-role")
                    .stringType()
                    .defaultValue("default")
                    .withDescription(
                            "IAM role ARN used by COPY, or 'default' for the default role.");

    public static final ConfigOption<String> SINK_ID =
            ConfigOptions.key("sink.id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Stable id that scopes the idempotency records; defaults to table-name.");

    public static final ConfigOption<String> COMMIT_LOG_TABLE =
            ConfigOptions.key("sink.commit-log-table")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Default: <schema of table-name>.flink_redshift_commit_log_<sink.id>.");

    public static final ConfigOption<MemorySize> FILE_MAX_SIZE =
            ConfigOptions.key("sink.file.max-size")
                    .memoryType()
                    .defaultValue(MemorySize.parse("256mb"))
                    .withDescription("Roll staged files after this many uncompressed bytes.");

    public static final ConfigOption<Integer> COMPRESSION_LEVEL =
            ConfigOptions.key("sink.file.compression-level")
                    .intType()
                    .defaultValue(1)
                    .withDescription("gzip level of staged files, 1..9.");

    public static final ConfigOption<Integer> COMMIT_MAX_RETRIES =
            ConfigOptions.key("sink.commit.max-retries")
                    .intType()
                    .defaultValue(5)
                    .withDescription(
                            "Retries of a failed Redshift commit transaction before the job fails.");

    public static final ConfigOption<Duration> COMMIT_RETRY_BACKOFF =
            ConfigOptions.key("sink.commit.retry-backoff")
                    .durationType()
                    .defaultValue(Duration.ofSeconds(2))
                    .withDescription("Initial backoff between commit retries (exponential).");

    public static final ConfigOption<Boolean> CLEANUP_STAGED_FILES =
            ConfigOptions.key("sink.cleanup-staged-files")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Delete staged files after a successful commit.");

    public static final ConfigOption<String> COPY_EXTRA_OPTIONS =
            ConfigOptions.key("sink.copy.extra-options")
                    .stringType()
                    .defaultValue("")
                    .withDescription("Appended verbatim to the COPY command.");

    public static final ConfigOption<InvalidRecordAction> INVALID_RECORD_ACTION =
            ConfigOptions.key("sink.invalid-record.action")
                    .enumType(InvalidRecordAction.class)
                    .defaultValue(InvalidRecordAction.FAIL)
                    .withDescription(
                            "FAIL | SKIP | DLQ for values Redshift cannot store exactly (NaN, NUL char, ...).");
}
