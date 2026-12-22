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

package org.apache.flink.connector.redshift.internal;

import org.apache.flink.connector.redshift.sink.RedshiftSinkConfig;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** SQL generated for the commit transaction (append and upsert). */
class TargetSqlTest {

    private static RedshiftSinkConfig.Builder base() {
        return RedshiftSinkConfig.builder()
                .jdbcUrl("jdbc:redshift://h:5439/db")
                .tableName("analytics.orders")
                .stagingUri("s3://bucket/prefix/")
                .awsRegion("us-east-1");
    }

    @Test
    void appendCopy() {
        RedshiftCommitService.TargetSql t =
                new RedshiftCommitService.TargetSql(
                        new SinkTarget(base().build(), new String[] {"id", "Name"}), 0);
        String sql = t.copySql("s3://bucket/prefix/manifests/x.manifest");
        assertThat(sql)
                .startsWith(
                        "COPY analytics.orders (\"id\", \"Name\") FROM 's3://bucket/prefix/manifests/x.manifest'")
                .contains("IAM_ROLE default")
                .contains(" MANIFEST GZIP ")
                .contains(RowEncoder.COPY_FORMAT_OPTIONS)
                .contains("MAXERROR 0")
                .contains("REGION 'us-east-1'");
    }

    @Test
    void explicitRoleAndExtraOptions() {
        RedshiftSinkConfig cfg =
                base().iamRole("arn:aws:iam::123456789012:role/r")
                        .copyExtraOptions("TRUNCATECOLUMNS")
                        .build();
        String sql =
                new RedshiftCommitService.TargetSql(new SinkTarget(cfg, new String[] {"id"}), 0)
                        .copySql("m");
        assertThat(sql)
                .contains("IAM_ROLE 'arn:aws:iam::123456789012:role/r'")
                .endsWith(" TRUNCATECOLUMNS");
    }

    @Test
    void upsertStatements() {
        RedshiftSinkConfig cfg = base().primaryKey("tenant", "id").build();
        RedshiftCommitService.TargetSql t =
                new RedshiftCommitService.TargetSql(
                        new SinkTarget(cfg, new String[] {"tenant", "id", "status"}), 3);
        assertThat(t.stage).isEqualTo("flink_redshift_stage_3");
        assertThat(t.createStageSql())
                .startsWith("CREATE TEMP TABLE flink_redshift_stage_3 DISTKEY(\"tenant\")")
                .endsWith("FROM analytics.orders t WHERE 1 = 0");
        // COPY goes into the stage, with the change metadata columns
        assertThat(t.copySql("m"))
                .startsWith(
                        "COPY flink_redshift_stage_3 (\"tenant\", \"id\", \"status\", __op, __run, __seq)");
        assertThat(t.deleteSql())
                .isEqualTo(
                        "DELETE FROM analytics.orders USING flink_redshift_stage_3 WHERE "
                                + "analytics.orders.\"tenant\" = flink_redshift_stage_3.\"tenant\" AND "
                                + "analytics.orders.\"id\" = flink_redshift_stage_3.\"id\"");
        // only the latest change per key survives, deletes are not re-inserted
        assertThat(t.insertLatestSql())
                .contains("PARTITION BY \"tenant\", \"id\" ORDER BY __run DESC, __seq DESC")
                .endsWith("WHERE __rn = 1 AND __op = 'U'");
    }
}
