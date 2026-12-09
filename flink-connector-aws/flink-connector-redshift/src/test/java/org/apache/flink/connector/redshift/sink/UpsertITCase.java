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
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.types.RowKind;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Upsert changelog with heavy per-key churn (in-batch duplicates), deletes and injected failures.
 * The final Redshift table must equal the state computed independently in Java.
 */
@EnabledIfEnvironmentVariable(named = "REDSHIFT_JDBC_URL", matches = ".+")
class UpsertITCase {
    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER = RedshiftTestSupport.miniCluster(16);

    static final String TABLE = "public.it_upsert";
    static final int P = 4;
    static final long M = 500_000L; // events per split
    static final long K = 20_000L; // keys per split
    static final AtomicInteger COMMITS = new AtomicInteger();

    static final class SimulatedCrash extends Error {
        SimulatedCrash(String m) {
            super(m);
        }
    }

    static long keyOf(long id) {
        long s = id / M, l = id % M;
        return s * K + Math.floorMod(l * 2654435761L + (l >>> 7) * 40503L, K);
    }

    static boolean isDelete(long id) {
        return (id % M) % 17 == 0;
    }

    static String status(long id) {
        return new String[] {"created", "paid", "shipped", "delivered", "refunded"}[(int) (id % 5)];
    }

    static BigDecimal amount(long id) {
        return BigDecimal.valueOf(id % 1_000_000, 2);
    }

    @Test
    void upsertExactlyOnce() throws Exception {
        RedshiftTestSupport.exec(
                "DROP TABLE IF EXISTS " + TABLE,
                "CREATE TABLE "
                        + TABLE
                        + " (order_id BIGINT NOT NULL, user_id BIGINT, status VARCHAR(16), "
                        + "amount DECIMAL(12,2), last_event BIGINT, updated_at TIMESTAMP) DISTKEY(order_id) SORTKEY(order_id)",
                "DROP TABLE IF EXISTS public.flink_redshift_commit_log_it_upsert");

        RedshiftCommitService.afterCommitHook =
                () -> {
                    int n = COMMITS.incrementAndGet();
                    if (n == 3) {
                        throw new RuntimeException("INJECTED: exception after COMMIT (retry path)");
                    }
                    if (n == 6) {
                        throw new SimulatedCrash("INJECTED: crash after COMMIT (restore path)");
                    }
                };

        RowType rowType =
                RowType.of(
                        new LogicalType[] {
                            new BigIntType(false),
                            new BigIntType(),
                            new VarCharType(16),
                            new DecimalType(12, 2),
                            new BigIntType(),
                            new TimestampType(3)
                        },
                        new String[] {
                            "order_id", "user_id", "status", "amount", "last_event", "updated_at"
                        });

        GeneratorFunction<Long, RowData> gen =
                id -> {
                    long key = keyOf(id);
                    RowKind kind =
                            isDelete(id)
                                    ? RowKind.DELETE
                                    : (id % 2 == 0 ? RowKind.INSERT : RowKind.UPDATE_AFTER);
                    return GenericRowData.ofKind(
                            kind,
                            key,
                            key % 9973,
                            StringData.fromString(status(id)),
                            DecimalData.fromBigDecimal(amount(id), 12, 2),
                            id,
                            TimestampData.fromEpochMillis(1_760_000_000_000L + id));
                };
        Configuration conf = new Configuration();
        conf.setString("restart-strategy.type", "fixed-delay");
        conf.setString("restart-strategy.fixed-delay.attempts", "10");
        conf.setString("restart-strategy.fixed-delay.delay", "1 s");
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(P);
        env.enableCheckpointing(1500);
        DataGeneratorSource<RowData> source =
                new DataGeneratorSource<>(
                        gen,
                        P * M,
                        RateLimiterStrategy.perSecond(150_000),
                        InternalTypeInfo.of(rowType));
        DataStream<RowData> in =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "changes")
                        .map(new FailOnce(M / 3))
                        .returns(InternalTypeInfo.of(rowType));
        in.sinkTo(
                        new RedshiftSink(
                                rowType,
                                RedshiftTestSupport.config(TABLE)
                                        .sinkId("it_upsert")
                                        .primaryKey("order_id")
                                        .build()))
                .setParallelism(P);
        long t0 = System.currentTimeMillis();
        env.execute("upsert-it");
        RedshiftCommitService.afterCommitHook = null;

        // independent expected state: per key, the last event (events of a key all live in one
        // split, in order)
        Map<Long, Long> expected = new HashMap<>();
        for (long id = 0; id < P * M; id++) {
            long key = keyOf(id);
            if (isDelete(id)) {
                expected.remove(key);
            } else {
                expected.put(key, id);
            }
        }
        int checked = 0, wrong = 0;
        try (Connection c = RedshiftTestSupport.connect();
                Statement st = c.createStatement()) {
            ResultSet rs =
                    st.executeQuery("SELECT count(*), count(DISTINCT order_id) FROM " + TABLE);
            rs.next();
            long rows = rs.getLong(1), distinct = rs.getLong(2);
            rs =
                    st.executeQuery(
                            "SELECT order_id, user_id, status, amount, last_event, updated_at FROM "
                                    + TABLE);
            while (rs.next()) {
                long key = rs.getLong(1), ev = rs.getLong(5);
                Long exp = expected.get(key);
                boolean ok =
                        exp != null
                                && exp == ev
                                && rs.getLong(2) == key % 9973
                                && status(ev).equals(rs.getString(3))
                                && amount(ev).compareTo(rs.getBigDecimal(4)) == 0
                                && rs.getTimestamp(6).toInstant().toEpochMilli()
                                                - (1_760_000_000_000L + ev)
                                        == 0;
                if (!ok && wrong++ < 10) {
                    System.out.println(
                            "WRONG key=" + key + " got event " + ev + " expected " + exp);
                }
                checked++;
            }
            System.out.printf(
                    "UPSERT RESULT events=%d keys_expected=%d rows=%d distinct_keys=%d wrong=%d elapsed=%ds commitsAttempted=%d%n",
                    P * M,
                    expected.size(),
                    rows,
                    distinct,
                    wrong,
                    (System.currentTimeMillis() - t0) / 1000,
                    COMMITS.get());
            assertThat(rows).as("row count").isEqualTo(expected.size());
            assertThat(distinct).as("no duplicate keys").isEqualTo(rows);
            assertThat(wrong).as("every key holds its last change").isEqualTo(0);
            assertThat(checked).isEqualTo(expected.size());
        }
    }

    /**
     * Flink SQL: an aggregation produces an upsert changelog (UPDATE_BEFORE/AFTER) into a PRIMARY
     * KEY table.
     */
    @Test
    void sqlAggregationUpsert() throws Exception {
        RedshiftTestSupport.exec(
                "DROP TABLE IF EXISTS public.it_upsert_sql",
                "CREATE TABLE public.it_upsert_sql (user_id VARCHAR(32) NOT NULL, cnt BIGINT, total DECIMAL(18,2))");
        Configuration conf = new Configuration();
        conf.setString("execution.checkpointing.interval", "1 s");
        conf.setString("restart-strategy.type", "none");
        conf.setString("table.exec.mini-batch.enabled", "false");
        TableEnvironment t =
                TableEnvironment.create(
                        EnvironmentSettings.newInstance()
                                .inStreamingMode()
                                .withConfiguration(conf)
                                .build());
        t.executeSql(
                "CREATE TABLE src (user_id STRING, amount DECIMAL(10,2)) WITH ('connector'='datagen', 'number-of-rows'='200000', "
                        + "'rows-per-second'='50000', 'fields.user_id.length'='1', 'fields.amount.min'='0', 'fields.amount.max'='100')");
        t.executeSql(
                "CREATE TABLE rs (user_id STRING, cnt BIGINT, total DECIMAL(18,2), PRIMARY KEY (user_id) NOT ENFORCED) WITH ("
                        + "'connector'='redshift', 'jdbc-url'='"
                        + RedshiftTestSupport.URL
                        + "', 'username'='"
                        + RedshiftTestSupport.USER
                        + "', "
                        + "'password'='"
                        + RedshiftTestSupport.PASSWORD
                        + "', 'table-name'='public.it_upsert_sql', "
                        + "'s3.staging-uri'='"
                        + RedshiftTestSupport.STAGING
                        + "', 'aws.region'='"
                        + RedshiftTestSupport.REGION
                        + "', 'sink.id'='it_upsert_sql'"
                        + ")");
        t.executeSql(
                "CREATE TABLE copy_sink (user_id STRING, cnt BIGINT, total DECIMAL(18,2), PRIMARY KEY (user_id) NOT ENFORCED) "
                        + "WITH ('connector'='print')");
        t.executeSql(
                        "INSERT INTO rs SELECT user_id, COUNT(*), CAST(SUM(amount) AS DECIMAL(18,2)) FROM src GROUP BY user_id")
                .await();
        try (Connection c = RedshiftTestSupport.connect();
                Statement st = c.createStatement()) {
            ResultSet rs =
                    st.executeQuery(
                            "SELECT count(*), count(DISTINCT user_id), sum(cnt) FROM public.it_upsert_sql");
            rs.next();
            System.out.printf(
                    "SQL UPSERT rows=%d distinct=%d sum(cnt)=%d%n",
                    rs.getLong(1), rs.getLong(2), rs.getLong(3));
            assertThat(rs.getLong(2)).as("one row per key").isEqualTo(rs.getLong(1));
            assertThat(rs.getLong(3))
                    .as("final counts add up to all source rows")
                    .isEqualTo(200_000L);
        }
    }

    static final class FailOnce extends RichMapFunction<RowData, RowData> {
        private final long after;
        private long seen;

        FailOnce(long after) {
            this.after = after;
        }

        @Override
        public RowData map(RowData r) {
            if (getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() == 1
                    && getRuntimeContext().getTaskInfo().getAttemptNumber() == 0
                    && ++seen == after) {
                throw new RuntimeException("INJECTED: task failure after " + after + " records");
            }
            return r;
        }
    }
}
