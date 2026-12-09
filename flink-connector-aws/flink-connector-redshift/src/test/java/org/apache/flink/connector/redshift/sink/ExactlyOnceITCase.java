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

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.connector.redshift.internal.RedshiftCommitService;
import org.apache.flink.connector.redshift.testutils.RedshiftTestSupport;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Writes N deterministic rows while injecting three kinds of failures and checks that Redshift
 * ends. up with exactly N distinct rows:
 *
 * <ol>
 *   <li>a task failure in the middle of the pipeline (writer state is lost, source replays)
 *   <li>an exception right after a successful COMMIT, handled by the in-process retry
 *   <li>a crash right after a successful COMMIT that fails the committer task (job restore path)
 *   <li>an Error between the COPY and the commit-log INSERT (the open transaction must be rolled
 *       back, never committed by switching the connection back to auto-commit)
 * </ol>
 */
@EnabledIfEnvironmentVariable(named = "REDSHIFT_JDBC_URL", matches = ".+")
class ExactlyOnceITCase {
    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER = RedshiftTestSupport.miniCluster(16);

    static final String TABLE = "public.it_eo";
    static final long N = 3_000_000L;
    static final AtomicInteger COMMITS = new AtomicInteger();
    static final AtomicInteger BEFORE_LOG = new AtomicInteger();

    /** thrown from the hook to escape the retry loop and fail the task. */
    static final class SimulatedCrash extends Error {
        SimulatedCrash(String m) {
            super(m);
        }
    }

    @Test
    void exactlyOnceUnderFailures() throws Exception {
        RedshiftTestSupport.exec(
                "DROP TABLE IF EXISTS " + TABLE,
                "CREATE TABLE "
                        + TABLE
                        + " (id BIGINT, user_id VARCHAR(64), event_type VARCHAR(32), "
                        + "ts TIMESTAMP, payload VARCHAR(1024))",
                "DROP TABLE IF EXISTS public.flink_redshift_commit_log_it_eo");

        RedshiftCommitService.afterCommitHook =
                () -> {
                    int n = COMMITS.incrementAndGet();
                    if (n == 2) {
                        throw new RuntimeException("INJECTED: exception after COMMIT (retry path)");
                    }
                    if (n == 4) {
                        throw new SimulatedCrash("INJECTED: crash after COMMIT (restore path)");
                    }
                };
        RedshiftCommitService.beforeCommitLogHook =
                () -> {
                    if (BEFORE_LOG.incrementAndGet() == 1) {
                        throw new SimulatedCrash("INJECTED: Error after COPY, before commit log");
                    }
                };

        RowType rowType =
                RowType.of(
                        new LogicalType[] {
                            new BigIntType(),
                            new VarCharType(64),
                            new VarCharType(32),
                            new TimestampType(3),
                            new VarCharType(1024)
                        },
                        new String[] {"id", "user_id", "event_type", "ts", "payload"});

        Configuration conf = new Configuration();
        conf.setString("restart-strategy.type", "fixed-delay");
        conf.setString("restart-strategy.fixed-delay.attempts", "10");
        conf.setString("restart-strategy.fixed-delay.delay", "1 s");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(4);
        env.enableCheckpointing(2000);

        GeneratorFunction<Long, RowData> gen =
                id ->
                        GenericRowData.of(
                                id,
                                StringData.fromString("u" + (id % 100_000)),
                                StringData.fromString(id % 10 == 0 ? "purchase" : "view"),
                                TimestampData.fromEpochMillis(1_760_000_000_000L + id),
                                StringData.fromString(
                                        "{\"page\":\"/p/"
                                                + (id % 997)
                                                + "\",\"seq\":"
                                                + id
                                                + ",\"txt\":\"a|b\\\\c\"}"));
        DataGeneratorSource<RowData> source =
                new DataGeneratorSource<>(
                        gen,
                        N,
                        RateLimiterStrategy.perSecond(250_000),
                        InternalTypeInfo.of(rowType));

        DataStream<RowData> in =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "gen")
                        .map(new FailOnce(N / 4 / 3))
                        .returns(InternalTypeInfo.of(rowType));
        in.sinkTo(
                        new RedshiftSink(
                                rowType,
                                RedshiftTestSupport.config(TABLE)
                                        .sinkId("it_eo")
                                        .maxFileBytes(8L << 20)
                                        .build()))
                .setParallelism(4);
        long t0 = System.currentTimeMillis();
        env.execute("exactly-once-it");
        long secs = (System.currentTimeMillis() - t0) / 1000;
        RedshiftCommitService.afterCommitHook = null;
        RedshiftCommitService.beforeCommitLogHook = null;

        try (Connection c = RedshiftTestSupport.connect();
                Statement st = c.createStatement()) {
            ResultSet rs =
                    st.executeQuery(
                            "SELECT count(*), count(DISTINCT id), sum(id), min(id), max(id), "
                                    + "sum(len(payload)), sum(CASE WHEN event_type='purchase' THEN 1 ELSE 0 END) FROM "
                                    + TABLE);
            rs.next();
            long cnt = rs.getLong(1), distinct = rs.getLong(2);
            String sum = rs.getString(3);
            System.out.printf(
                    "RESULT rows=%d distinct=%d sum=%s min=%d max=%d payloadLen=%d purchases=%d elapsed=%ds commitsAttempted=%d%n",
                    cnt,
                    distinct,
                    sum,
                    rs.getLong(4),
                    rs.getLong(5),
                    rs.getLong(6),
                    rs.getLong(7),
                    secs,
                    COMMITS.get());
            rs =
                    st.executeQuery(
                            "SELECT count(*), sum(row_count), sum(file_count) FROM public.flink_redshift_commit_log_it_eo WHERE sink_id='it_eo'");
            rs.next();
            System.out.printf(
                    "COMMIT_LOG batches=%d rows=%d files=%d%n",
                    rs.getLong(1), rs.getLong(2), rs.getLong(3));
            assertThat(cnt).as("row count").isEqualTo(N);
            assertThat(distinct).as("distinct ids").isEqualTo(N);
            assertThat(sum).as("sum of ids").isEqualTo(String.valueOf(N * (N - 1) / 2));
            assertThat(rs.getLong(2) >= 0 ? countPurchases(st) : -1)
                    .as("purchases")
                    .isEqualTo(N / 10);
        }
    }

    private static long countPurchases(Statement st) throws Exception {
        ResultSet rs =
                st.executeQuery("SELECT count(*) FROM " + TABLE + " WHERE event_type='purchase'");
        rs.next();
        return rs.getLong(1);
    }

    /** Fails subtask 0 once (first attempt) after it processed {@code after} records. */
    static final class FailOnce extends RichMapFunction<RowData, RowData> {
        private final long after;
        private long seen;

        FailOnce(long after) {
            this.after = after;
        }

        @Override
        public RowData map(RowData r) {
            if (getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() == 0
                    && getRuntimeContext().getTaskInfo().getAttemptNumber() == 0
                    && ++seen == after) {
                throw new RuntimeException("INJECTED: task failure after " + after + " records");
            }
            return r;
        }
    }
}
