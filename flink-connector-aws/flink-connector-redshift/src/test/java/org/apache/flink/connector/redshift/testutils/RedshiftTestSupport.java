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

package org.apache.flink.connector.redshift.testutils;

import org.apache.flink.connector.redshift.sink.RedshiftSinkConfig;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.test.junit5.MiniClusterExtension;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

/**
 * Settings of the integration tests against a real Amazon Redshift (cluster or Serverless). They
 * run only when {@code REDSHIFT_JDBC_URL} is set; see the module README.
 *
 * <ul>
 *   <li>{@code REDSHIFT_JDBC_URL}, {@code REDSHIFT_USER}, {@code REDSHIFT_PASSWORD}
 *   <li>{@code REDSHIFT_STAGING_URI}: s3://bucket/prefix readable by the Redshift default IAM role
 *   <li>{@code AWS_REGION} (default us-east-1); S3 credentials from the default provider chain
 * </ul>
 */
public final class RedshiftTestSupport {
    public static final String URL = System.getenv("REDSHIFT_JDBC_URL");
    public static final String USER = System.getenv("REDSHIFT_USER");
    public static final String PASSWORD = System.getenv("REDSHIFT_PASSWORD");
    public static final String STAGING = System.getenv("REDSHIFT_STAGING_URI");
    public static final String REGION = System.getenv().getOrDefault("AWS_REGION", "us-east-1");

    private RedshiftTestSupport() {}

    public static MiniClusterExtension miniCluster(int slots) {
        return new MiniClusterExtension(
                new MiniClusterResourceConfiguration.Builder()
                        .setNumberTaskManagers(1)
                        .setNumberSlotsPerTaskManager(slots)
                        .build());
    }

    public static Connection connect() throws SQLException {
        Properties p = new Properties();
        p.setProperty("user", USER);
        p.setProperty("password", PASSWORD);
        return DriverManager.getConnection(URL, p);
    }

    public static void exec(String... sqls) throws SQLException {
        try (Connection c = connect();
                Statement st = c.createStatement()) {
            for (String s : sqls) {
                st.execute(s);
            }
        }
    }

    public static RedshiftSinkConfig.Builder config(String table) {
        return RedshiftSinkConfig.builder()
                .jdbcUrl(URL)
                .username(USER)
                .password(PASSWORD)
                .tableName(table)
                .stagingUri(STAGING)
                .awsRegion(REGION)
                .iamRole("default");
    }
}
