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

package org.apache.flink.connector.redshift.sink;

import org.apache.flink.connector.aws.config.AWSConfigConstants;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedshiftSinkConfigTest {

    private static RedshiftSinkConfig.Builder base() {
        return RedshiftSinkConfig.builder()
                .jdbcUrl("jdbc:redshift://h:5439/db")
                .tableName("public.events");
    }

    @Test
    void defaults() {
        RedshiftSinkConfig c =
                base().stagingUri("s3://bucket/a/b//").awsRegion("us-east-1").build();
        assertThat(c.getStagingBucket()).isEqualTo("bucket");
        assertThat(c.getStagingPrefix()).isEqualTo("a/b");
        assertThat(c.getSinkId()).isEqualTo("public.events");
        assertThat(c.getCommitLogTable())
                .isEqualTo("public.flink_redshift_commit_log_public_events");
        assertThat(c.getIamRole()).isEqualTo("default");
        assertThat(c.isUpsert()).isFalse();
        assertThat(c.getInvalidRecordAction()).isEqualTo(InvalidRecordAction.FAIL);
        assertThat(c.getAwsProperties().getProperty(AWSConfigConstants.AWS_REGION))
                .isEqualTo("us-east-1");
    }

    @Test
    void sinkIdScopesTheCommitLog() {
        RedshiftSinkConfig c =
                base().stagingUri("s3://bucket").sinkId("Orders-EU").primaryKey("id").build();
        assertThat(c.getStagingPrefix()).isEmpty();
        assertThat(c.getCommitLogTable()).isEqualTo("public.flink_redshift_commit_log_orders_eu");
        assertThat(c.isUpsert()).isTrue();
        assertThat(base().stagingUri("s3://b").commitLogTable("x.log").build().getCommitLogTable())
                .isEqualTo("x.log");
    }

    @Test
    void validation() {
        assertThatThrownBy(() -> base().stagingUri("gs://bucket").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> base().stagingUri("s3://b").s3PartSizeBytes(1024).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> base().stagingUri("s3://b").compressionLevel(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                RedshiftSinkConfig.builder()
                                        .tableName("t")
                                        .stagingUri("s3://b")
                                        .build())
                .isInstanceOf(NullPointerException.class);
    }
}
