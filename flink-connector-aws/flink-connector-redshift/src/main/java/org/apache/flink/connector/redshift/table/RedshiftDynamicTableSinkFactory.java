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

import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.connector.aws.util.AWSGeneralUtil;
import org.apache.flink.connector.redshift.sink.RedshiftSinkConfig;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.factories.DynamicTableSinkFactory;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.table.types.logical.RowType;

import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.AWS_CONFIG_PROPERTIES;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.AWS_REGION;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.CLEANUP_STAGED_FILES;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.COMMIT_LOG_TABLE;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.COMMIT_MAX_RETRIES;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.COMMIT_RETRY_BACKOFF;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.COMPRESSION_LEVEL;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.COPY_EXTRA_OPTIONS;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.FILE_MAX_SIZE;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.IAM_ROLE;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.INVALID_RECORD_ACTION;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.JDBC_URL;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.PASSWORD;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.S3_MAX_INFLIGHT_PARTS;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.S3_PART_SIZE;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.SINK_ID;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.STAGING_URI;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.TABLE_NAME;
import static org.apache.flink.connector.redshift.table.RedshiftConnectorOptions.USERNAME;

/** Factory of the {@code redshift} table sink. */
@Internal
public final class RedshiftDynamicTableSinkFactory implements DynamicTableSinkFactory {
    public static final String IDENTIFIER = "redshift";

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> s = new HashSet<>();
        s.add(JDBC_URL);
        s.add(TABLE_NAME);
        s.add(STAGING_URI);
        s.add(AWS_REGION);
        return s;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> s = new HashSet<>();
        s.add(USERNAME);
        s.add(PASSWORD);
        s.add(AWS_CONFIG_PROPERTIES);
        s.add(S3_PART_SIZE);
        s.add(S3_MAX_INFLIGHT_PARTS);
        s.add(IAM_ROLE);
        s.add(SINK_ID);
        s.add(COMMIT_LOG_TABLE);
        s.add(FILE_MAX_SIZE);
        s.add(COMPRESSION_LEVEL);
        s.add(COMMIT_MAX_RETRIES);
        s.add(COMMIT_RETRY_BACKOFF);
        s.add(CLEANUP_STAGED_FILES);
        s.add(COPY_EXTRA_OPTIONS);
        s.add(INVALID_RECORD_ACTION);
        s.add(FactoryUtil.SINK_PARALLELISM);
        return s;
    }

    @Override
    public DynamicTableSink createDynamicTableSink(Context context) {
        FactoryUtil.TableFactoryHelper helper = FactoryUtil.createTableFactoryHelper(this, context);
        helper.validate();
        ReadableConfig o = helper.getOptions();
        Properties aws = awsProperties(o);
        AWSGeneralUtil.validateAwsConfiguration(aws);

        RowType rowType = (RowType) context.getPhysicalRowDataType().getLogicalType();
        RedshiftSinkConfig.Builder b =
                RedshiftSinkConfig.builder()
                        .jdbcUrl(o.get(JDBC_URL))
                        .username(o.getOptional(USERNAME).orElse(null))
                        .password(o.getOptional(PASSWORD).orElse(null))
                        .tableName(o.get(TABLE_NAME))
                        .stagingUri(o.get(STAGING_URI))
                        .awsProperties(aws)
                        .s3PartSizeBytes((int) o.get(S3_PART_SIZE).getBytes())
                        .s3MaxInflightParts(o.get(S3_MAX_INFLIGHT_PARTS))
                        .iamRole(o.get(IAM_ROLE))
                        .sinkId(o.getOptional(SINK_ID).orElse(null))
                        .commitLogTable(o.getOptional(COMMIT_LOG_TABLE).orElse(null))
                        .maxFileBytes(o.get(FILE_MAX_SIZE).getBytes())
                        .compressionLevel(o.get(COMPRESSION_LEVEL))
                        .commitMaxRetries(o.get(COMMIT_MAX_RETRIES))
                        .commitRetryBackoff(o.get(COMMIT_RETRY_BACKOFF))
                        .cleanupStagedFiles(o.get(CLEANUP_STAGED_FILES))
                        .copyExtraOptions(o.get(COPY_EXTRA_OPTIONS))
                        .invalidRecordAction(o.get(INVALID_RECORD_ACTION));
        context.getCatalogTable()
                .getResolvedSchema()
                .getPrimaryKey()
                .map(UniqueConstraint::getColumns)
                .ifPresent(cols -> b.primaryKey(cols.toArray(new String[0])));
        int parallelism = o.getOptional(FactoryUtil.SINK_PARALLELISM).orElse(-1);
        return new RedshiftDynamicSink(b.build(), rowType, parallelism);
    }

    static Properties awsProperties(ReadableConfig o) {
        Properties p = new Properties();
        Map<String, String> extra = o.getOptional(AWS_CONFIG_PROPERTIES).orElse(null);
        if (extra != null) {
            extra.forEach((k, v) -> p.setProperty("aws." + k, v));
        }
        p.setProperty(AWS_REGION.key(), o.get(AWS_REGION));
        return p;
    }
}
