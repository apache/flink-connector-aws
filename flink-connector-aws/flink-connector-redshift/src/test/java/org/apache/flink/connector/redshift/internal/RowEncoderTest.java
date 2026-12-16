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

import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.BooleanType;
import org.apache.flink.table.types.logical.DateType;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.DoubleType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.TimestampType;
import org.apache.flink.table.types.logical.VarBinaryType;
import org.apache.flink.table.types.logical.VarCharType;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RowEncoderTest {

    private static String enc(LogicalType t, Object v) {
        RowEncoder e = new RowEncoder(new String[] {"c"}, new LogicalType[] {t});
        ByteBuf b = new ByteBuf(16);
        e.encode(GenericRowData.of(v), b);
        String s = b.toString();
        assertThat(s.charAt(s.length() - 1)).isEqualTo('\n');
        return s.substring(0, s.length() - 1);
    }

    @Test
    void strings() {
        VarCharType t = new VarCharType(VarCharType.MAX_LENGTH);
        assertThat(enc(t, StringData.fromString("abc"))).isEqualTo("abc");
        assertThat(enc(t, StringData.fromString(""))).isEqualTo("");
        assertThat(enc(t, null)).isEqualTo("\u0001");
        assertThat(enc(t, StringData.fromString("a|b\\c\nd\re"))).isEqualTo("a\\|b\\\\c\\\nd\\\re");
        assertThat(enc(t, StringData.fromString("\\N"))).isEqualTo("\\\\N");
        assertThat(enc(t, StringData.fromString("张三😀\t\""))).isEqualTo("张三😀\t\"");
        assertThat(enc(t, StringData.fromString("a\u0001b"))).isEqualTo("a\u0001b");
        assertThatThrownBy(() -> enc(t, StringData.fromString("x\u0000y")))
                .isInstanceOf(InvalidRecordException.class);
        assertThatThrownBy(() -> enc(t, StringData.fromString("\u0001")))
                .isInstanceOf(InvalidRecordException.class);
    }

    @Test
    void numbersAndBooleans() {
        assertThat(enc(new BigIntType(), Long.MIN_VALUE)).isEqualTo("-9223372036854775808");
        assertThat(enc(new BigIntType(), 0L)).isEqualTo("0");
        assertThat(enc(new BigIntType(), 123L)).isEqualTo("123");
        assertThat(enc(new BooleanType(), true)).isEqualTo("t");
        assertThatThrownBy(() -> enc(new DoubleType(), Double.NaN))
                .isInstanceOf(InvalidRecordException.class);
        assertThatThrownBy(() -> enc(new DoubleType(), Double.MIN_VALUE))
                .isInstanceOf(InvalidRecordException.class);
        assertThat(enc(new org.apache.flink.table.types.logical.FloatType(), 0.1f))
                .isEqualTo("0.10000000149011612");
        assertThat(enc(new DoubleType(), Double.NEGATIVE_INFINITY)).isEqualTo("-Infinity");
        assertThat(enc(new DoubleType(), 1e-300)).isEqualTo("1.0E-300");
        assertThat(
                        enc(
                                new DecimalType(38, 18),
                                DecimalData.fromBigDecimal(
                                        new BigDecimal("12345678901234567890.123456789012345678"),
                                        38,
                                        18)))
                .isEqualTo("12345678901234567890.123456789012345678");
        assertThat(
                        enc(
                                new DecimalType(10, 6),
                                DecimalData.fromBigDecimal(new BigDecimal("-0.000001"), 10, 6)))
                .isEqualTo("-0.000001");
    }

    @Test
    void temporal() {
        assertThat(enc(new DateType(), (int) LocalDate.of(2026, 11, 4).toEpochDay()))
                .isEqualTo("2026-11-04");
        assertThat(enc(new DateType(), (int) LocalDate.of(1, 1, 1).toEpochDay()))
                .isEqualTo("0001-01-01");
        assertThat(
                        enc(
                                new TimestampType(6),
                                TimestampData.fromLocalDateTime(
                                        LocalDateTime.of(2026, 11, 4, 1, 2, 3, 123_456_000))))
                .isEqualTo("2026-11-04 01:02:03.123456");
        assertThat(
                        enc(
                                new TimestampType(3),
                                TimestampData.fromLocalDateTime(
                                        LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_000_000))))
                .isEqualTo("1969-12-31 23:59:59.999000");
        assertThat(
                        enc(
                                new LocalZonedTimestampType(3),
                                TimestampData.fromLocalDateTime(
                                        LocalDateTime.of(2026, 11, 4, 1, 2, 3))))
                .isEqualTo("2026-11-04 01:02:03.000000+00");
        assertThatThrownBy(
                        () ->
                                new RowEncoder(
                                        new String[] {"c"},
                                        new LogicalType[] {new TimestampType(9)}))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void binary() {
        assertThat(enc(new VarBinaryType(10), new byte[] {0, (byte) 0xff, 0x10}))
                .isEqualTo("00ff10");
    }
}
