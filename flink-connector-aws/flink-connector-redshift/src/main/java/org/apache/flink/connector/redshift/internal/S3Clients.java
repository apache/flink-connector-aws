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

import org.apache.flink.annotation.Internal;
import org.apache.flink.connector.aws.util.AWSClientUtil;
import org.apache.flink.connector.aws.util.AWSGeneralUtil;

import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.retry.RetryMode;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpConfigurationOption;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.utils.AttributeMap;

import java.time.Duration;
import java.util.Properties;

/**
 * Creates the S3 client used for staging, configured from the standard {@code aws.*} properties.
 */
@Internal
public final class S3Clients {
    static final String USER_AGENT_PREFIX_FORMAT = "Apache Flink %s (%s) Redshift Connector";
    static final String CLIENT_USER_AGENT_PREFIX = "aws.redshift.client.user-agent-prefix";

    private S3Clients() {}

    /** S3 client plus its HTTP client; closing it closes both. */
    public static final class Handle implements AutoCloseable {
        public final S3Client s3;
        private final SdkHttpClient http;

        Handle(S3Client s3, SdkHttpClient http) {
            this.s3 = s3;
            this.http = http;
        }

        @Override
        public void close() {
            s3.close();
            http.close();
        }
    }

    public static Handle create(Properties awsProperties, int maxConnections) {
        SdkHttpClient http =
                AWSGeneralUtil.createSyncHttpClient(
                        AttributeMap.builder()
                                .put(SdkHttpConfigurationOption.MAX_CONNECTIONS, maxConnections)
                                .put(
                                        SdkHttpConfigurationOption.CONNECTION_TIMEOUT,
                                        Duration.ofSeconds(10))
                                .put(
                                        SdkHttpConfigurationOption.READ_TIMEOUT,
                                        Duration.ofSeconds(60))
                                .build(),
                        ApacheHttpClient.builder());
        S3Client s3 =
                AWSClientUtil.createAwsSyncClient(
                        awsProperties,
                        http,
                        S3Client.builder(),
                        ClientOverrideConfiguration.builder().retryStrategy(RetryMode.STANDARD),
                        USER_AGENT_PREFIX_FORMAT,
                        CLIENT_USER_AGENT_PREFIX);
        return new Handle(s3, http);
    }
}
