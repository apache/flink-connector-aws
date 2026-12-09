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
import org.apache.flink.connector.redshift.sink.RedshiftSinkConfig;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.table.data.RowData;
import org.apache.flink.types.RowKind;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.zip.GZIPOutputStream;

/**
 * Phase 1 of the two-phase commit, independent of the Flink operator API so that both the
 * operator-based sink ({@code RedshiftWriterOperator}) and the Sink V2 writer share it.
 *
 * <p>Encodes rows into gzip text files that are streamed to S3 (multipart upload) while data
 * arrives. {@link #drain(long)} seals the open file and returns everything staged since the
 * previous call as one {@link CommitBatch}; it is called right before every checkpoint barrier.
 * Nothing is kept across checkpoints: rows staged after the last drain are re-produced by the
 * replayed source after a failure, and files of an aborted attempt are never committed.
 */
@Internal
public final class StagingWriter implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(StagingWriter.class);

    private final RedshiftSinkConfig config;
    private final RowEncoder encoder;
    private final int targetIndex;
    private final int subtask;

    private final S3Clients.Handle s3Handle;
    private final S3Client s3;
    private final ExecutorService uploadPool;
    private final ByteBuf rowBuf;
    private final String runId;
    // upsert mode: per-subtask ordering of changes (all changes of a key go to the same subtask)
    private final int[] keyPos;
    private final long runEpochMs;
    private long seq;

    // current open file
    private S3MultipartOutputStream s3Out;
    private GZIPOutputStream gzOut;
    private String currentUri;
    private long currentRows;
    private long currentRawBytes;

    // files sealed since the last drain
    private final List<String> sealedUris = new ArrayList<>();
    private final List<Long> sealedRows = new ArrayList<>();
    private final List<Long> sealedBytes = new ArrayList<>();
    private long fileSeq;

    private final Counter rowsCounter;
    private final Counter filesCounter;
    private final Counter bytesCounter;
    private final Counter invalidCounter;
    private long lastInvalidLog;

    // dead letter output (one gzip JSON-lines file per checkpoint interval, only when needed)
    private S3MultipartOutputStream dlqS3;
    private GZIPOutputStream dlqOut;
    private long dlqSeq;

    public StagingWriter(
            RedshiftSinkConfig config,
            RowEncoder encoder,
            int targetIndex,
            int subtask,
            MetricGroup metrics) {
        this.config = config;
        this.encoder = encoder;
        this.targetIndex = targetIndex;
        this.subtask = subtask;
        int inflight = config.getS3MaxInflightParts();
        this.s3Handle = S3Clients.create(config.getAwsProperties(), inflight + 4);
        this.s3 = s3Handle.s3;
        this.uploadPool =
                Executors.newFixedThreadPool(
                        inflight,
                        r -> {
                            Thread t = new Thread(r, "redshift-sink-s3-upload-" + subtask);
                            t.setDaemon(true);
                            return t;
                        });
        this.rowBuf = new ByteBuf(4096);
        this.runId = UUID.randomUUID().toString();
        this.runEpochMs = System.currentTimeMillis();
        this.keyPos = keyPositions(encoder.getNames(), config.getPrimaryKey());
        this.rowsCounter = metrics.counter("redshiftRowsStaged");
        this.filesCounter = metrics.counter("redshiftFilesStaged");
        this.bytesCounter = metrics.counter("redshiftBytesStaged");
        this.invalidCounter = metrics.counter("redshiftInvalidRecords");
    }

    /** Encodes and stages one row (or handles it according to the invalid-record policy). */
    public void write(RowData row) throws IOException {
        RowKind kind = row.getRowKind();
        rowBuf.reset();
        if (config.isUpsert()) {
            if (kind == RowKind.UPDATE_BEFORE) {
                return; // superseded by the following UPDATE_AFTER
            }
            for (int p : keyPos) {
                if (row.isNullAt(p)) {
                    handleInvalid(
                            row,
                            new InvalidRecordException(
                                    "primary key column " + encoder.getNames()[p] + " is NULL"));
                    return;
                }
            }
            try {
                encoder.encodeFields(row, rowBuf);
            } catch (InvalidRecordException e) {
                handleInvalid(row, e);
                return;
            }
            rowBuf.write(RowEncoder.DELIMITER);
            rowBuf.write(kind == RowKind.DELETE ? 'D' : 'U');
            rowBuf.write(RowEncoder.DELIMITER);
            rowBuf.writeLong(runEpochMs);
            rowBuf.write(RowEncoder.DELIMITER);
            rowBuf.writeLong(seq++);
            rowBuf.write('\n');
        } else {
            if (kind != RowKind.INSERT) {
                throw new IllegalStateException(
                        "Received "
                                + kind
                                + " but the sink is in append mode; "
                                + "declare a primary key to enable upsert mode");
            }
            try {
                encoder.encode(row, rowBuf);
            } catch (InvalidRecordException e) {
                handleInvalid(row, e);
                return;
            }
        }
        if (gzOut == null) {
            openFile();
        }
        gzOut.write(rowBuf.array(), 0, rowBuf.size());
        currentRows++;
        currentRawBytes += rowBuf.size();
        rowsCounter.inc();
        if (currentRawBytes >= config.getMaxFileBytes()) {
            sealFile();
        }
    }

    private void handleInvalid(RowData row, InvalidRecordException e) throws IOException {
        switch (config.getInvalidRecordAction()) {
            case FAIL:
                throw new IOException(
                        "Record cannot be loaded into Redshift exactly: "
                                + e.getMessage()
                                + " (set 'sink.invalid-record.action' to SKIP or DLQ to tolerate such records)",
                        e);
            case SKIP:
                break;
            case DLQ:
                writeDlq(row, e.getMessage());
                break;
            default:
                throw new IllegalStateException();
        }
        invalidCounter.inc();
        long now = System.currentTimeMillis();
        if (now - lastInvalidLog > 10_000) {
            lastInvalidLog = now;
            LOG.warn(
                    "Invalid record handled with action {} (total so far {}): {}",
                    config.getInvalidRecordAction(),
                    invalidCounter.getCount(),
                    e.getMessage());
        }
    }

    private void writeDlq(RowData row, String reason) throws IOException {
        if (dlqOut == null) {
            String prefix =
                    config.getStagingPrefix().isEmpty() ? "" : config.getStagingPrefix() + "/";
            String key =
                    prefix
                            + "dlq/"
                            + LocalDate.now(ZoneOffset.UTC)
                            + "/"
                            + sanitize(config.getSinkId())
                            + "/"
                            + runId
                            + "-"
                            + subtask
                            + "-"
                            + (dlqSeq++)
                            + ".jsonl.gz";
            dlqS3 =
                    new S3MultipartOutputStream(
                            s3,
                            uploadPool,
                            config.getStagingBucket(),
                            key,
                            config.getS3PartSizeBytes(),
                            1);
            dlqOut = new GZIPOutputStream(dlqS3, 64 * 1024);
        }
        StringBuilder sb = new StringBuilder("{\"reason\":");
        jsonString(sb, reason);
        sb.append(",\"row\":");
        jsonString(sb, encoder.describe(row));
        sb.append("}\n");
        dlqOut.write(sb.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    private void sealDlq() throws IOException {
        if (dlqOut != null) {
            dlqOut.close();
            dlqOut = null;
            dlqS3 = null;
        }
    }

    private static void jsonString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '"' || c == '\\') {
                sb.append('\\').append(c);
            } else if (c < 0x20) {
                sb.append(String.format("\\u%04x", (int) c));
            } else {
                sb.append(c);
            }
        }
        sb.append('"');
    }

    private void openFile() throws IOException {
        String day = LocalDate.now(ZoneOffset.UTC).toString();
        String prefix = config.getStagingPrefix().isEmpty() ? "" : config.getStagingPrefix() + "/";
        String key =
                prefix
                        + "data/"
                        + day
                        + "/"
                        + sanitize(config.getSinkId())
                        + "/"
                        + runId
                        + "-"
                        + subtask
                        + "-"
                        + (fileSeq++)
                        + ".gz";
        currentUri = "s3://" + config.getStagingBucket() + "/" + key;
        s3Out =
                new S3MultipartOutputStream(
                        s3,
                        uploadPool,
                        config.getStagingBucket(),
                        key,
                        config.getS3PartSizeBytes(),
                        config.getS3MaxInflightParts());
        final int level = config.getCompressionLevel();
        gzOut =
                new GZIPOutputStream(s3Out, 256 * 1024) {
                    {
                        def.setLevel(level);
                    }
                };
        currentRows = 0;
        currentRawBytes = 0;
    }

    private void sealFile() throws IOException {
        if (gzOut == null) {
            return;
        }
        gzOut.close(); // finishes gzip trailer and completes the S3 upload
        sealedUris.add(currentUri);
        sealedRows.add(currentRows);
        sealedBytes.add(s3Out.getTotalBytes());
        filesCounter.inc();
        bytesCounter.inc(s3Out.getTotalBytes());
        gzOut = null;
        s3Out = null;
        currentUri = null;
    }

    public CommitBatch drain(long checkpointId) throws IOException {
        sealFile();
        sealDlq();
        if (sealedUris.isEmpty()) {
            return null;
        }
        int n = sealedUris.size();
        long[] rows = new long[n];
        long[] bytes = new long[n];
        long total = 0;
        for (int i = 0; i < n; i++) {
            rows[i] = sealedRows.get(i);
            bytes[i] = sealedBytes.get(i);
            total += rows[i];
        }
        CommitBatch batch =
                new CommitBatch(
                                UUID.randomUUID().toString(),
                                checkpointId,
                                subtask,
                                total,
                                sealedUris.toArray(new String[0]),
                                rows,
                                bytes)
                        .withTarget(targetIndex);
        LOG.debug("subtask {} sealed {}", subtask, batch);
        sealedUris.clear();
        sealedRows.clear();
        sealedBytes.clear();
        return batch;
    }

    /** Aborts the unfinished file of a failed/cancelled attempt and releases resources. */
    @Override
    public void close() {
        if (s3Out != null) {
            s3Out.abort();
        }
        if (dlqS3 != null) {
            dlqS3.abort();
        }
        uploadPool.shutdownNow();
        s3Handle.close();
    }

    public static int[] keyPositions(String[] names, String[] keys) {
        int[] pos = new int[keys.length];
        for (int i = 0; i < keys.length; i++) {
            pos[i] = java.util.Arrays.asList(names).indexOf(keys[i]);
            if (pos[i] < 0) {
                throw new IllegalArgumentException(
                        "primary key column " + keys[i] + " is not in the row type");
            }
        }
        return pos;
    }

    public static String sanitize(String s) {
        return s.replaceAll("[^A-Za-z0-9_.-]", "_");
    }
}
