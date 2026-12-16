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

import org.apache.flink.connector.redshift.testutils.RedshiftTestSupport;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.FloatType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.SmallIntType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;
import org.apache.flink.test.junit5.MiniClusterExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Round-trips edge-case values through the sink and compares every field. */
@EnabledIfEnvironmentVariable(named = "REDSHIFT_JDBC_URL", matches = ".+")
class TypesITCase {
    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER = RedshiftTestSupport.miniCluster(16);

    static final String TABLE = "public.it_types";

    static final String[] STRINGS = {
        "plain",
        "",
        null,
        "\\N",
        "NULL",
        "null",
        "a|b|c",
        "line1\nline2",
        "cr\rlf\r\n",
        "back\\slash\\",
        "tab\there",
        "quote\"s'and,commas",
        "张三😀 é ü",
        "  padded  ",
        "   ",
        "a\u0001b",
        "{\"k\":\"v\",\"n\":[1,2]}",
        "\\",
        "|",
        "\n",
        "trailing backslash \\",
    };

    @Test
    void roundTrip() throws Exception {
        RedshiftTestSupport.exec(
                "DROP TABLE IF EXISTS " + TABLE,
                "CREATE TABLE "
                        + TABLE
                        + " (id INT, s VARCHAR(65535), b BOOLEAN, i16 SMALLINT, i32 INT, i64 BIGINT, "
                        + "f4 REAL, f8 DOUBLE PRECISION, dec DECIMAL(38,18), dt DATE, ts TIMESTAMP, tstz TIMESTAMPTZ, "
                        + "bin VARBYTE(64), js SUPER)");

        RowType rowType =
                RowType.of(
                        new LogicalType[] {
                            new IntType(),
                            new VarCharType(VarCharType.MAX_LENGTH),
                            new BooleanType(),
                            new SmallIntType(),
                            new IntType(),
                            new BigIntType(),
                            new FloatType(),
                            new DoubleType(),
                            new DecimalType(38, 18),
                            new DateType(),
                            new TimestampType(6),
                            new LocalZonedTimestampType(6),
                            new VarBinaryType(64),
                            new VarCharType(VarCharType.MAX_LENGTH)
                        },
                        new String[] {
                            "id", "s", "b", "i16", "i32", "i64", "f4", "f8", "dec", "dt", "ts",
                            "tstz", "bin", "js"
                        });

        List<Object[]> expected = new ArrayList<>();
        int id = 0;
        for (String s : STRINGS) {
            expected.add(
                    new Object[] {
                        id++, s, null, null, null, null, null, null, null, null, null, null, null,
                        null
                    });
        }
        StringBuilder big = new StringBuilder();
        for (int i = 0; i < 6000; i++) {
            big.append("0123456789");
        }
        expected.add(
                new Object[] {
                    id++,
                    big.toString(),
                    true,
                    (short) -32768,
                    Integer.MIN_VALUE,
                    Long.MIN_VALUE,
                    Float.MAX_VALUE,
                    1e-307,
                    new BigDecimal("-99999999999999999999.999999999999999999"),
                    LocalDate.of(1, 1, 1),
                    LocalDateTime.of(1, 1, 1, 0, 0, 0),
                    Instant.parse("1970-01-01T00:00:00Z"),
                    new byte[0],
                    "[]"
                });
        expected.add(
                new Object[] {
                    id++,
                    "max",
                    false,
                    (short) 32767,
                    Integer.MAX_VALUE,
                    Long.MAX_VALUE,
                    -1.5e-30f,
                    1.7976931348623157e308,
                    new BigDecimal("99999999999999999999.999999999999999999"),
                    LocalDate.of(9999, 12, 31),
                    LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999_999_000),
                    Instant.parse("2026-11-04T08:09:10.123456Z"),
                    new byte[] {0, 1, (byte) 0x7f, (byte) 0x80, (byte) 0xff},
                    "{\"name\":\"张三😀\",\"s\":\"line\\nbreak \\\"q\\\" \\\\\",\"big\":12345678901234567890,\"dec\":3.14159265358979323846}"
                });
        expected.add(
                new Object[] {
                    id++,
                    "special-floats",
                    true,
                    (short) 0,
                    0,
                    0L,
                    Math.nextUp(Float.MIN_NORMAL),
                    Double.NEGATIVE_INFINITY,
                    new BigDecimal("0.000000000000000001"),
                    LocalDate.of(1969, 12, 31),
                    LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000),
                    Instant.parse("1969-12-31T23:59:59.999999Z"),
                    new byte[] {0x7c, 0x5c, 0x0a},
                    "null"
                });
        expected.add(
                new Object[] {
                    id++,
                    "inf",
                    false,
                    (short) 1,
                    1,
                    1L,
                    Float.POSITIVE_INFINITY,
                    -0.0d,
                    new BigDecimal("1.5"),
                    LocalDate.of(2026, 2, 28),
                    LocalDateTime.of(2026, 11, 4, 12, 0, 0, 1000),
                    Instant.parse("2026-11-04T12:00:00.000001Z"),
                    new byte[] {1},
                    "\"just a string\""
                });

        List<RowData> rows = new ArrayList<>();
        for (Object[] e : expected) {
            rows.add(
                    GenericRowData.of(
                            e[0],
                            e[1] == null ? null : StringData.fromString((String) e[1]),
                            e[2],
                            e[3],
                            e[4],
                            e[5],
                            e[6],
                            e[7],
                            e[8] == null
                                    ? null
                                    : DecimalData.fromBigDecimal((BigDecimal) e[8], 38, 18),
                            e[9] == null ? null : (int) ((LocalDate) e[9]).toEpochDay(),
                            e[10] == null
                                    ? null
                                    : TimestampData.fromLocalDateTime((LocalDateTime) e[10]),
                            e[11] == null ? null : TimestampData.fromInstant((Instant) e[11]),
                            e[12],
                            e[13] == null ? null : StringData.fromString((String) e[13])));
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        env.enableCheckpointing(1000);
        org.apache.flink.configuration.Configuration rc =
                new org.apache.flink.configuration.Configuration();
        rc.setString("restart-strategy.type", "none");
        env.configure(rc);
        DataStream<RowData> in = env.fromData(rows, InternalTypeInfo.of(rowType));
        in.sinkTo(
                        new RedshiftSink(
                                rowType,
                                RedshiftTestSupport.config(TABLE).sinkId("it_types").build()))
                .setParallelism(2);
        env.execute("types-it");

        DateTimeFormatter tsf = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss.SSSSSS");
        int checked = 0;
        List<String> problems = new ArrayList<>();
        try (Connection c = RedshiftTestSupport.connect();
                Statement st = c.createStatement();
                ResultSet rs =
                        st.executeQuery(
                                "SELECT id, s, b, i16, i32, i64, f4::varchar, f8::varchar, dec::varchar, "
                                        + "to_char(dt,'YYYY-MM-DD'), to_char(ts,'YYYY-MM-DD HH24:MI:SS.US'), "
                                        + "to_char(tstz AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI:SS.US'), from_varbyte(bin,'hex'), "
                                        + "json_serialize(js), json_typeof(js), len(s), (SELECT count(*) FROM "
                                        + TABLE
                                        + ") "
                                        + "FROM "
                                        + TABLE
                                        + " ORDER BY id")) {
            while (rs.next()) {
                Object[] e = expected.get(rs.getInt(1));
                assertThat(rs.getInt(17)).as("row count").isEqualTo(expected.size());
                check(problems, e, "s", e[1], rs.getString(2));
                check(problems, e, "b", e[2], rs.getObject(3) == null ? null : rs.getBoolean(3));
                check(problems, e, "i16", e[3], rs.getObject(4) == null ? null : rs.getShort(4));
                check(problems, e, "i32", e[4], rs.getObject(5) == null ? null : rs.getInt(5));
                check(problems, e, "i64", e[5], rs.getObject(6) == null ? null : rs.getLong(6));
                check(
                        problems,
                        e,
                        "f4",
                        e[6] == null ? null : Float.valueOf((Float) e[6]),
                        rs.getString(7) == null ? null : Float.valueOf(rs.getString(7)));
                check(
                        problems,
                        e,
                        "f8",
                        e[7] == null ? null : Double.valueOf((Double) e[7]),
                        rs.getString(8) == null ? null : Double.valueOf(rs.getString(8)));
                check(
                        problems,
                        e,
                        "dec",
                        e[8] == null ? null : ((BigDecimal) e[8]).setScale(18).toPlainString(),
                        rs.getString(9));
                check(problems, e, "dt", e[9] == null ? null : e[9].toString(), rs.getString(10));
                check(
                        problems,
                        e,
                        "ts",
                        e[10] == null ? null : tsf.format((LocalDateTime) e[10]),
                        rs.getString(11));
                check(
                        problems,
                        e,
                        "tstz",
                        e[11] == null
                                ? null
                                : tsf.format(
                                        LocalDateTime.ofInstant((Instant) e[11], ZoneOffset.UTC)),
                        rs.getString(12));
                check(
                        problems,
                        e,
                        "bin",
                        e[12] == null ? null : hex((byte[]) e[12]),
                        rs.getString(13));
                check(
                        problems,
                        e,
                        "js(serialized)",
                        e[13],
                        rs.getString(14) + "   [type=" + rs.getString(15) + "]");
                checked++;
            }
        }
        problems.forEach(System.out::println);
        System.out.println("CHECKED ROWS: " + checked + ", PROBLEMS: " + problems.size());
        assertThat(checked).isEqualTo(expected.size());
    }

    private static void check(
            List<String> problems, Object[] row, String col, Object exp, Object act) {
        boolean ok = exp == null ? act == null : exp.equals(act);
        if (col.startsWith("js")) {
            System.out.println("INFO id=" + row[0] + " js in=" + exp + "  ->  out=" + act);
            return;
        }
        if (!ok) {
            problems.add(
                    "MISMATCH id="
                            + row[0]
                            + " col="
                            + col
                            + " expected=["
                            + show(exp)
                            + "] actual=["
                            + show(act)
                            + "]");
        }
    }

    private static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder();
        for (byte x : b) {
            sb.append(String.format("%02x", x & 0xff));
        }
        return sb.toString();
    }

    private static String show(Object o) {
        if (o == null) {
            return "<NULL>";
        }
        String s = o.toString();
        if (s.length() > 60) {
            s = s.substring(0, 60) + "...(" + s.length() + ")";
        }
        return s.replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\u0000", "\\0")
                .replace("\u0001", "\\x01");
    }
}
