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

import org.apache.flink.annotation.PublicEvolving;
import org.apache.flink.connector.aws.config.AWSConfigConstants;

import java.io.Serializable;
import java.time.Duration;
import java.util.Objects;
import java.util.Properties;

/** Immutable configuration of the {@link RedshiftSink}. */
@PublicEvolving
public final class RedshiftSinkConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    // ---- Redshift ----
    private final String jdbcUrl;
    private final Properties jdbcProperties;
    private final String tableName;
    private final String iamRole;
    private final String commitLogTable;
    private final String sinkId;
    private final String copyExtraOptions;

    // ---- S3 staging ----
    private final String stagingBucket;
    private final String stagingPrefix;
    private final Properties awsProperties;
    private final int s3PartSizeBytes;
    private final int s3MaxInflightParts;

    // ---- files ----
    private final long maxFileBytes;
    private final int compressionLevel;

    // ---- commit ----
    private final int commitMaxRetries;
    private final Duration commitRetryBackoff;
    private final boolean cleanupStagedFiles;
    private final InvalidRecordAction invalidRecordAction;
    private final String[] primaryKey;

    private RedshiftSinkConfig(Builder b) {
        this.jdbcUrl = Objects.requireNonNull(b.jdbcUrl, "jdbcUrl");
        this.jdbcProperties = b.jdbcProperties;
        this.tableName = Objects.requireNonNull(b.tableName, "tableName");
        this.iamRole = b.iamRole == null || b.iamRole.isEmpty() ? "default" : b.iamRole;
        this.sinkId = b.sinkId == null || b.sinkId.isEmpty() ? b.tableName : b.sinkId;
        // One commit log per sink by default: a shared log table would make concurrent sinks
        // conflict under Redshift's serializable isolation.
        this.commitLogTable =
                b.commitLogTable != null && !b.commitLogTable.isEmpty()
                        ? b.commitLogTable
                        : schemaOf(b.tableName)
                                + ".flink_redshift_commit_log_"
                                + this.sinkId.toLowerCase().replaceAll("[^a-z0-9_]", "_");
        this.copyExtraOptions = b.copyExtraOptions == null ? "" : b.copyExtraOptions;
        String uri = Objects.requireNonNull(b.stagingUri, "stagingUri");
        if (!uri.startsWith("s3://")) {
            throw new IllegalArgumentException("staging uri must start with s3:// : " + uri);
        }
        String rest = uri.substring(5);
        int slash = rest.indexOf('/');
        this.stagingBucket = slash < 0 ? rest : rest.substring(0, slash);
        String prefix = slash < 0 ? "" : rest.substring(slash + 1);
        while (prefix.endsWith("/")) {
            prefix = prefix.substring(0, prefix.length() - 1);
        }
        this.stagingPrefix = prefix;
        this.awsProperties = new Properties();
        this.awsProperties.putAll(b.awsProperties);
        if (b.s3PartSizeBytes < 5 * 1024 * 1024) {
            throw new IllegalArgumentException("s3 part size must be >= 5MB");
        }
        this.s3PartSizeBytes = b.s3PartSizeBytes;
        this.s3MaxInflightParts = Math.max(1, b.s3MaxInflightParts);
        this.maxFileBytes = b.maxFileBytes;
        if (b.compressionLevel < 1 || b.compressionLevel > 9) {
            throw new IllegalArgumentException("compression level must be 1..9");
        }
        this.compressionLevel = b.compressionLevel;
        this.commitMaxRetries = b.commitMaxRetries;
        this.commitRetryBackoff = b.commitRetryBackoff;
        this.cleanupStagedFiles = b.cleanupStagedFiles;
        this.invalidRecordAction = b.invalidRecordAction;
        this.primaryKey = b.primaryKey == null ? new String[0] : b.primaryKey.clone();
    }

    private static String schemaOf(String table) {
        int dot = table.lastIndexOf('.');
        return dot > 0 ? table.substring(0, dot) : "public";
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getJdbcUrl() {
        return jdbcUrl;
    }

    public Properties getJdbcProperties() {
        return jdbcProperties;
    }

    public String getTableName() {
        return tableName;
    }

    public String getIamRole() {
        return iamRole;
    }

    public String getCommitLogTable() {
        return commitLogTable;
    }

    public String getSinkId() {
        return sinkId;
    }

    public String getCopyExtraOptions() {
        return copyExtraOptions;
    }

    public String getStagingBucket() {
        return stagingBucket;
    }

    public String getStagingPrefix() {
        return stagingPrefix;
    }

    /** AWS client properties ({@link AWSConfigConstants}) used for the S3 staging client. */
    public Properties getAwsProperties() {
        Properties p = new Properties();
        p.putAll(awsProperties);
        return p;
    }

    public int getS3PartSizeBytes() {
        return s3PartSizeBytes;
    }

    public int getS3MaxInflightParts() {
        return s3MaxInflightParts;
    }

    public long getMaxFileBytes() {
        return maxFileBytes;
    }

    public int getCompressionLevel() {
        return compressionLevel;
    }

    public int getCommitMaxRetries() {
        return commitMaxRetries;
    }

    public Duration getCommitRetryBackoff() {
        return commitRetryBackoff;
    }

    public boolean isCleanupStagedFiles() {
        return cleanupStagedFiles;
    }

    public InvalidRecordAction getInvalidRecordAction() {
        return invalidRecordAction;
    }

    /** Primary key columns; non-empty means upsert mode (changelog with updates / deletes). */
    public String[] getPrimaryKey() {
        return primaryKey.clone();
    }

    public boolean isUpsert() {
        return primaryKey.length > 0;
    }

    /** Builder of {@link RedshiftSinkConfig}. */
    @PublicEvolving
    public static final class Builder {
        private String jdbcUrl;
        private final Properties jdbcProperties = new Properties();
        private String tableName;
        private String iamRole;
        private String commitLogTable;
        private String sinkId;
        private String copyExtraOptions;
        private String stagingUri;
        private final Properties awsProperties = new Properties();
        private int s3PartSizeBytes = 16 * 1024 * 1024;
        private int s3MaxInflightParts = 4;
        private long maxFileBytes = 256L * 1024 * 1024;
        private int compressionLevel = 1;
        private int commitMaxRetries = 5;
        private Duration commitRetryBackoff = Duration.ofSeconds(2);
        private boolean cleanupStagedFiles = true;
        private InvalidRecordAction invalidRecordAction = InvalidRecordAction.FAIL;
        private String[] primaryKey;

        private Builder() {}

        /** JDBC URL of the Redshift cluster or Serverless workgroup. */
        public Builder jdbcUrl(String v) {
            this.jdbcUrl = v;
            return this;
        }

        public Builder username(String v) {
            if (v != null) {
                jdbcProperties.setProperty("user", v);
            }
            return this;
        }

        public Builder password(String v) {
            if (v != null) {
                jdbcProperties.setProperty("password", v);
            }
            return this;
        }

        /** Any other Redshift JDBC driver property (e.g. IAM authentication settings). */
        public Builder jdbcProperty(String k, String v) {
            jdbcProperties.setProperty(k, v);
            return this;
        }

        /** Target table, {@code schema.table}. It must exist. */
        public Builder tableName(String v) {
            this.tableName = v;
            return this;
        }

        /** IAM role ARN used by COPY, or "default" for the cluster / namespace default role. */
        public Builder iamRole(String v) {
            this.iamRole = v;
            return this;
        }

        /** Commit-log table (default {@code <schema>.flink_redshift_commit_log_<sink id>}). */
        public Builder commitLogTable(String v) {
            this.commitLogTable = v;
            return this;
        }

        /**
         * Stable identifier of this sink; scopes the idempotency records. Defaults to the table.
         */
        public Builder sinkId(String v) {
            this.sinkId = v;
            return this;
        }

        /** Extra COPY options appended verbatim. */
        public Builder copyExtraOptions(String v) {
            this.copyExtraOptions = v;
            return this;
        }

        /** {@code s3://bucket/prefix} where files are staged before COPY. */
        public Builder stagingUri(String v) {
            this.stagingUri = v;
            return this;
        }

        /** AWS client properties for the S3 client ({@link AWSConfigConstants}). */
        public Builder awsProperties(Properties v) {
            this.awsProperties.putAll(v);
            return this;
        }

        /** Shortcut for {@code aws.region}. */
        public Builder awsRegion(String v) {
            if (v != null) {
                this.awsProperties.setProperty(AWSConfigConstants.AWS_REGION, v);
            }
            return this;
        }

        public Builder s3PartSizeBytes(int v) {
            this.s3PartSizeBytes = v;
            return this;
        }

        public Builder s3MaxInflightParts(int v) {
            this.s3MaxInflightParts = v;
            return this;
        }

        /** Roll staged files once this many uncompressed bytes were written. */
        public Builder maxFileBytes(long v) {
            this.maxFileBytes = v;
            return this;
        }

        public Builder compressionLevel(int v) {
            this.compressionLevel = v;
            return this;
        }

        public Builder commitMaxRetries(int v) {
            this.commitMaxRetries = v;
            return this;
        }

        public Builder commitRetryBackoff(Duration v) {
            this.commitRetryBackoff = v;
            return this;
        }

        public Builder cleanupStagedFiles(boolean v) {
            this.cleanupStagedFiles = v;
            return this;
        }

        public Builder invalidRecordAction(InvalidRecordAction v) {
            this.invalidRecordAction = v;
            return this;
        }

        /** Enables upsert mode keyed on these columns. */
        public Builder primaryKey(String... v) {
            this.primaryKey = v;
            return this;
        }

        public RedshiftSinkConfig build() {
            return new RedshiftSinkConfig(this);
        }
    }
}
