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

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.redshift.testutils.RedshiftTestSupport;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.RegisterExtension;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Object;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** Flink SQL: 'connector' = 'redshift' with the DLQ policy for values Redshift cannot store. */
@EnabledIfEnvironmentVariable(named = "REDSHIFT_JDBC_URL", matches = ".+")
class RedshiftSqlITCase {
    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER = RedshiftTestSupport.miniCluster(16);

    @Test
    void sqlWithDlq() throws Exception {
        RedshiftTestSupport.exec(
                "DROP TABLE IF EXISTS public.it_sql",
                "CREATE TABLE public.it_sql (id INT, name VARCHAR(100), score DOUBLE PRECISION, ts TIMESTAMP, props SUPER)");
        String sinkId = "it_sql_" + System.currentTimeMillis();

        Configuration conf = new Configuration();
        conf.setString("execution.checkpointing.interval", "1 s");
        conf.setString("restart-strategy.type", "none");
        TableEnvironment t =
                TableEnvironment.create(
                        EnvironmentSettings.newInstance()
                                .inStreamingMode()
                                .withConfiguration(conf)
                                .build());
        t.executeSql(
                "CREATE TABLE rs_sink (id INT, name STRING, score DOUBLE, ts TIMESTAMP(3), props STRING) WITH ("
                        + "'connector' = 'redshift',"
                        + "'jdbc-url' = '"
                        + RedshiftTestSupport.URL
                        + "',"
                        + "'username' = '"
                        + RedshiftTestSupport.USER
                        + "',"
                        + "'password' = '"
                        + RedshiftTestSupport.PASSWORD
                        + "',"
                        + "'table-name' = 'public.it_sql',"
                        + "'s3.staging-uri' = '"
                        + RedshiftTestSupport.STAGING
                        + "',"
                        + "'aws.region' = '"
                        + RedshiftTestSupport.REGION
                        + "',"
                        + "'sink.id' = '"
                        + sinkId
                        + "',"
                        + "'sink.invalid-record.action' = 'DLQ'"
                        + ")");
        t.executeSql(
                        "INSERT INTO rs_sink VALUES "
                                + "(1, 'ok', 1.5, TIMESTAMP '2026-11-04 10:00:00.123', '{\"a\":1}'),"
                                + "(2, 'nan score', CAST('NaN' AS DOUBLE), TIMESTAMP '2026-11-04 10:00:00', '{}'),"
                                + "(3, CONCAT('nul', CHR(0), 'char'), 2.0, TIMESTAMP '2026-11-04 10:00:00', '{}'),"
                                + "(4, 'pipe|and\\back', -0.25, TIMESTAMP '2026-11-04 10:00:00.999', '{\"b\":[1,2]}'),"
                                + "(5, CAST(NULL AS STRING), CAST(NULL AS DOUBLE), CAST(NULL AS TIMESTAMP(3)), CAST(NULL AS STRING))")
                .await();

        try (Connection c = RedshiftTestSupport.connect();
                Statement st = c.createStatement()) {
            ResultSet rs =
                    st.executeQuery(
                            "SELECT id, name, score, ts, json_serialize(props) FROM public.it_sql ORDER BY id");
            StringBuilder got = new StringBuilder();
            int n = 0;
            while (rs.next()) {
                n++;
                got.append(rs.getInt(1))
                        .append('|')
                        .append(rs.getString(2))
                        .append('|')
                        .append(rs.getString(3))
                        .append('|')
                        .append(rs.getString(4))
                        .append('|')
                        .append(rs.getString(5))
                        .append('\n');
            }
            System.out.print("LOADED ROWS:\n" + got);
            assertThat(n)
                    .as("rows 1, 4, 5 are loadable; 2 (NaN) and 3 (NUL) go to the DLQ")
                    .isEqualTo(3);
        }
        String bucket = RedshiftTestSupport.STAGING.substring(5).split("/", 2)[0];
        String prefix = RedshiftTestSupport.STAGING.substring(5).split("/", 2)[1] + "/dlq/";
        try (S3Client s3 =
                S3Client.builder().region(Region.of(RedshiftTestSupport.REGION)).build()) {
            List<String> keys =
                    s3
                            .listObjectsV2Paginator(b -> b.bucket(bucket).prefix(prefix))
                            .contents()
                            .stream()
                            .map(S3Object::key)
                            .filter(k -> k.contains(sinkId))
                            .collect(Collectors.toList());
            StringBuilder dlq = new StringBuilder();
            for (String k : keys) {
                byte[] gz = s3.getObjectAsBytes(b -> b.bucket(bucket).key(k)).asByteArray();
                dlq.append(
                        new String(
                                new java.util.zip.GZIPInputStream(
                                                new java.io.ByteArrayInputStream(gz))
                                        .readAllBytes(),
                                java.nio.charset.StandardCharsets.UTF_8));
            }
            System.out.print("DLQ (" + keys.size() + " files):\n" + dlq);
            assertThat(dlq.toString().split("\n").length).isEqualTo(2);
            assertThat(dlq.toString().contains("NaN")).isTrue();
        }
    }
}
