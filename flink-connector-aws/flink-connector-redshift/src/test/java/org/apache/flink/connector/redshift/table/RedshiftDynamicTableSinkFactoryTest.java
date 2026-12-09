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

import org.apache.flink.connector.aws.config.AWSConfigConstants;
import org.apache.flink.connector.redshift.sink.InvalidRecordAction;
import org.apache.flink.connector.redshift.sink.RedshiftSinkConfig;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.ValidationException;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.factories.utils.FactoryMocks;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedshiftDynamicTableSinkFactoryTest {

    private static Map<String, String> options() {
        Map<String, String> o = new HashMap<>();
        o.put("connector", "redshift");
        o.put("jdbc-url", "jdbc:redshift://h:5439/db");
        o.put("username", "u");
        o.put("password", "p");
        o.put("table-name", "public.orders");
        o.put("s3.staging-uri", "s3://bucket/stage");
        o.put("aws.region", "eu-west-1");
        return o;
    }

    private static ResolvedSchema schema(boolean withKey) {
        return new ResolvedSchema(
                Arrays.asList(
                        Column.physical("id", DataTypes.BIGINT().notNull()),
                        Column.physical("status", DataTypes.STRING())),
                Collections.emptyList(),
                withKey
                        ? UniqueConstraint.primaryKey("pk", Collections.singletonList("id"))
                        : null);
    }

    @Test
    void appendSink() {
        Map<String, String> o = options();
        o.put("sink.invalid-record.action", "DLQ");
        o.put("aws.credentials.provider", "BASIC");
        o.put("aws.credentials.provider.basic.accesskeyid", "ak");
        o.put("aws.credentials.provider.basic.secretkey", "sk");
        o.put("sink.parallelism", "3");
        DynamicTableSink s = FactoryMocks.createTableSink(schema(false), o);
        assertThat(s).isInstanceOf(RedshiftDynamicSink.class);
        RedshiftSinkConfig c = ((RedshiftDynamicSink) s).getConfig();
        assertThat(c.isUpsert()).isFalse();
        assertThat(c.getTableName()).isEqualTo("public.orders");
        assertThat(c.getStagingBucket()).isEqualTo("bucket");
        assertThat(c.getInvalidRecordAction()).isEqualTo(InvalidRecordAction.DLQ);
        assertThat(c.getAwsProperties().getProperty(AWSConfigConstants.AWS_REGION))
                .isEqualTo("eu-west-1");
        assertThat(c.getAwsProperties().getProperty(AWSConfigConstants.AWS_CREDENTIALS_PROVIDER))
                .isEqualTo("BASIC");
        assertThat(c.getJdbcProperties().getProperty("user")).isEqualTo("u");
        assertThat(((RedshiftDynamicSink) s).getParallelism()).isEqualTo(3);
        assertThat(s.getChangelogMode(ChangelogMode.all())).isEqualTo(ChangelogMode.insertOnly());
    }

    @Test
    void primaryKeyMeansUpsert() {
        DynamicTableSink s = FactoryMocks.createTableSink(schema(true), options());
        assertThat(((RedshiftDynamicSink) s).getConfig().getPrimaryKey()).containsExactly("id");
        assertThat(s.getChangelogMode(ChangelogMode.all())).isEqualTo(ChangelogMode.upsert());
    }

    @Test
    void requiredOptions() {
        Map<String, String> o = options();
        o.remove("aws.region");
        assertThatThrownBy(() -> FactoryMocks.createTableSink(schema(false), o))
                .isInstanceOf(ValidationException.class);
        Map<String, String> o2 = options();
        o2.put("sink.commit.async", "true"); // operator-only option of the standalone connector
        assertThatThrownBy(() -> FactoryMocks.createTableSink(schema(false), o2))
                .isInstanceOf(ValidationException.class);
    }
}
