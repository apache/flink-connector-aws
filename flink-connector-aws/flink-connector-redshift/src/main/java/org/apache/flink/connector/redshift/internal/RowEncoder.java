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
import org.apache.flink.table.data.DecimalData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.types.logical.DecimalType;
import org.apache.flink.table.types.logical.LocalZonedTimestampType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.TimestampType;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;

/**
 * Encodes {@link RowData} into Redshift COPY text format:
 *
 * <pre>
 * COPY ... DELIMITER '|' ESCAPE NULL AS '\x01' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' DATEFORMAT 'YYYY-MM-DD'
 * </pre>
 *
 * <ul>
 *   <li>fields separated by '|', rows terminated by '\n'
 *   <li>'\\', '|', '\n', '\r' inside values are escaped with a backslash
 *   <li>SQL NULL is the single byte 0x01. A string value that is exactly "\u0001" cannot be
 *       distinguished from NULL by Redshift, so it is rejected instead of silently becoming NULL.
 * </ul>
 *
 * <p>Verified against Redshift: with ESCAPE, NULL AS is compared after unescaping, and an empty
 * unquoted field loads as an empty string (not NULL).
 */
@Internal
public final class RowEncoder implements Serializable {
    private static final long serialVersionUID = 1L;

    public static final byte DELIMITER = '|';
    public static final byte NULL_MARKER = 0x01;

    /** COPY options that must match this encoding. NULL AS carries the raw 0x01 character. */
    public static final String COPY_FORMAT_OPTIONS =
            "DELIMITER '|' ESCAPE NULL AS '\u0001' TIMEFORMAT 'YYYY-MM-DD HH:MI:SS' DATEFORMAT 'YYYY-MM-DD'";

    private static final byte[] HEX = "0123456789abcdef".getBytes(StandardCharsets.US_ASCII);

    private final LogicalType[] types;
    private final String[] names;
    private transient FieldEncoder[] encoders;
    private transient RowData.FieldGetter[] getters;
    private transient DateCache dateCache;

    public RowEncoder(String[] names, LogicalType[] types) {
        this.names = names;
        this.types = types;
        for (int i = 0; i < types.length; i++) {
            validate(names[i], types[i]);
        }
    }

    /** Throws if a type cannot be represented exactly in Redshift. */
    public static void validate(String name, LogicalType t) {
        switch (t.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case DATE:
            case BINARY:
            case VARBINARY:
                return;
            case DECIMAL:
                if (((DecimalType) t).getPrecision() > 38) {
                    throw new IllegalArgumentException(
                            "Column " + name + ": Redshift DECIMAL precision is at most 38");
                }
                return;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                if (((TimestampType) t).getPrecision() > 6) {
                    throw new IllegalArgumentException(
                            "Column "
                                    + name
                                    + ": Redshift TIMESTAMP stores microseconds; declare TIMESTAMP(6) or lower to avoid silent truncation");
                }
                return;
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                if (((LocalZonedTimestampType) t).getPrecision() > 6) {
                    throw new IllegalArgumentException(
                            "Column "
                                    + name
                                    + ": Redshift TIMESTAMPTZ stores microseconds; declare TIMESTAMP_LTZ(6) or lower");
                }
                return;
            default:
                throw new IllegalArgumentException(
                        "Column "
                                + name
                                + ": type "
                                + t
                                + " is not supported by the Redshift sink (serialize it to STRING first)");
        }
    }

    private void init() {
        encoders = new FieldEncoder[types.length];
        getters = new RowData.FieldGetter[types.length];
        dateCache = new DateCache();
        for (int i = 0; i < types.length; i++) {
            getters[i] = RowData.createFieldGetter(types[i], i);
            encoders[i] = encoderFor(names[i], types[i]);
        }
    }

    /**
     * Appends one encoded row (including the trailing newline) to {@code out}.
     *
     * @throws InvalidRecordException if a value cannot be stored exactly in Redshift; {@code out}
     *     is restored to its previous size in that case
     */
    public void encode(RowData row, ByteBuf out) {
        encodeFields(row, out);
        out.write('\n');
    }

    /** Like {@link #encode} but without the trailing newline, so callers can append columns. */
    public void encodeFields(RowData row, ByteBuf out) {
        int start = out.size();
        try {
            encodeUnchecked(row, out);
        } catch (IllegalArgumentException e) {
            out.setSize(start);
            throw new InvalidRecordException(e.getMessage());
        }
    }

    private void encodeUnchecked(RowData row, ByteBuf out) {
        if (encoders == null) {
            init();
        }
        for (int i = 0; i < encoders.length; i++) {
            if (i > 0) {
                out.write(DELIMITER);
            }
            if (row.isNullAt(i)) {
                out.write(NULL_MARKER);
            } else {
                encoders[i].encode(row, i, out);
            }
        }
    }

    public String[] getNames() {
        return names.clone();
    }

    /** Human readable "col=value, ..." rendering of a row, used for dead-letter records. */
    public String describe(RowData row) {
        if (encoders == null) {
            init();
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < getters.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            Object v = getters[i].getFieldOrNull(row);
            sb.append(names[i]).append('=');
            sb.append(
                    v instanceof byte[]
                            ? java.util.Arrays.toString((byte[]) v)
                            : String.valueOf(v));
        }
        return sb.toString();
    }

    private interface FieldEncoder extends Serializable {
        void encode(RowData row, int pos, ByteBuf out);
    }

    private FieldEncoder encoderFor(String name, LogicalType t) {
        switch (t.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                return (row, pos, out) -> writeEscaped(name, row.getString(pos).toBytes(), out);
            case BOOLEAN:
                return (row, pos, out) -> out.write(row.getBoolean(pos) ? 't' : 'f');
            case TINYINT:
                return (row, pos, out) -> out.writeLong(row.getByte(pos));
            case SMALLINT:
                return (row, pos, out) -> out.writeLong(row.getShort(pos));
            case INTEGER:
                return (row, pos, out) -> out.writeLong(row.getInt(pos));
            case BIGINT:
                return (row, pos, out) -> out.writeLong(row.getLong(pos));
            case FLOAT:
                return (row, pos, out) -> out.writeAscii(floatText(row.getFloat(pos), name));
            case DOUBLE:
                return (row, pos, out) -> out.writeAscii(doubleText(row.getDouble(pos), name));
            case DECIMAL:
                {
                    DecimalType dt = (DecimalType) t;
                    int p = dt.getPrecision(), s = dt.getScale();
                    return (row, pos, out) -> {
                        DecimalData d = row.getDecimal(pos, p, s);
                        out.writeAscii(d.toBigDecimal().toPlainString());
                    };
                }
            case DATE:
                return (row, pos, out) -> dateCache.write(row.getInt(pos), name, out);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                {
                    int p = ((TimestampType) t).getPrecision();
                    return (row, pos, out) ->
                            writeTimestamp(row.getTimestamp(pos, p), false, name, out);
                }
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                {
                    int p = ((LocalZonedTimestampType) t).getPrecision();
                    return (row, pos, out) ->
                            writeTimestamp(row.getTimestamp(pos, p), true, name, out);
                }
            case BINARY:
            case VARBINARY:
                return (row, pos, out) -> {
                    byte[] b = row.getBinary(pos);
                    for (byte x : b) {
                        out.write(HEX[(x >> 4) & 0xF]);
                        out.write(HEX[x & 0xF]);
                    }
                };
            default:
                throw new IllegalArgumentException("unsupported type " + t);
        }
    }

    static String floatText(float f, String column) {
        if (Float.isNaN(f)) {
            throw new IllegalArgumentException(
                    "Column " + column + ": NaN cannot be loaded by Redshift COPY");
        }
        if (Float.isInfinite(f)) {
            return f > 0 ? "Infinity" : "-Infinity";
        }
        // Redshift REAL rejects magnitudes below 1.175494e-38, i.e. subnormals and Float.MIN_NORMAL
        // itself
        if (f != 0 && Math.abs(f) <= Float.MIN_NORMAL) {
            throw new IllegalArgumentException(
                    "Column "
                            + column
                            + ": REAL "
                            + f
                            + " is below the smallest magnitude Redshift accepts (1.175494e-38)");
        }
        // The shortest float text (e.g. "1.17549435E-38") can parse to a double slightly outside
        // the
        // float range, which Redshift rejects. The exact value of the float printed as a double
        // always
        // parses back to the identical float.
        return Double.toString((double) f);
    }

    static String doubleText(double d, String column) {
        if (Double.isNaN(d)) {
            throw new IllegalArgumentException(
                    "Column " + column + ": NaN cannot be loaded by Redshift COPY");
        }
        if (d != 0 && Math.abs(d) < Double.MIN_NORMAL) {
            throw new IllegalArgumentException(
                    "Column "
                            + column
                            + ": subnormal DOUBLE "
                            + d
                            + " is outside the range Redshift accepts (smallest magnitude "
                            + Double.MIN_NORMAL
                            + ")");
        }
        if (Double.isInfinite(d)) {
            return d > 0 ? "Infinity" : "-Infinity";
        }
        return Double.toString(d);
    }

    private static void writeEscaped(String column, byte[] utf8, ByteBuf out) {
        if (utf8.length == 1 && utf8[0] == NULL_MARKER) {
            throw new IllegalArgumentException(
                    "Column "
                            + column
                            + ": the string value \"\\u0001\" is reserved as the NULL marker and cannot be loaded exactly");
        }
        out.ensure(utf8.length * 2);
        byte[] buf = out.array();
        int n = out.size();
        for (byte b : utf8) {
            if (b == 0) {
                throw new IllegalArgumentException(
                        "Column "
                                + column
                                + ": string contains U+0000 (NUL); Redshift stores it but clients read the value truncated");
            }
            // all escaped bytes are ASCII, so they never occur inside a multi-byte UTF-8 sequence
            if (b == '\\' || b == '|' || b == '\n' || b == '\r') {
                buf[n++] = '\\';
            }
            buf[n++] = b;
        }
        out.setSize(n);
    }

    private void writeTimestamp(TimestampData ts, boolean utc, String column, ByteBuf out) {
        long millis = ts.getMillisecond();
        long day = Math.floorDiv(millis, 86_400_000L);
        long msOfDay = Math.floorMod(millis, 86_400_000L);
        dateCache.write((int) day, column, out);
        out.write(' ');
        int h = (int) (msOfDay / 3_600_000),
                m = (int) (msOfDay / 60_000 % 60),
                s = (int) (msOfDay / 1000 % 60);
        int micros = (int) (msOfDay % 1000) * 1000 + ts.getNanoOfMillisecond() / 1000;
        out.write2(h);
        out.write(':');
        out.write2(m);
        out.write(':');
        out.write2(s);
        out.write('.');
        out.writePadded(micros, 6);
        if (utc) {
            out.write('+');
            out.write('0');
            out.write('0');
        }
    }

    /**
     * Caches the formatted yyyy-MM-dd of the most recent day (event streams are mostly "today").
     */
    private static final class DateCache {
        private int day = Integer.MIN_VALUE;
        private final byte[] text = new byte[10];

        void write(int epochDay, String column, ByteBuf out) {
            if (epochDay != day) {
                java.time.LocalDate d = java.time.LocalDate.ofEpochDay(epochDay);
                int y = d.getYear();
                if (y < 1 || y > 9999) {
                    throw new IllegalArgumentException(
                            "Column " + column + ": date " + d + " is outside 0001-9999");
                }
                text[0] = (byte) ('0' + y / 1000);
                text[1] = (byte) ('0' + y / 100 % 10);
                text[2] = (byte) ('0' + y / 10 % 10);
                text[3] = (byte) ('0' + y % 10);
                text[4] = '-';
                text[5] = (byte) ('0' + d.getMonthValue() / 10);
                text[6] = (byte) ('0' + d.getMonthValue() % 10);
                text[7] = '-';
                text[8] = (byte) ('0' + d.getDayOfMonth() / 10);
                text[9] = (byte) ('0' + d.getDayOfMonth() % 10);
                day = epochDay;
            }
            out.write(text, 0, 10);
        }
    }
}
