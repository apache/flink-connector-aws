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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;

/**
 * Streams bytes to one S3 object. Parts are uploaded in the background with at most {@code
 * maxInflight} concurrent uploads, so memory is bounded by (maxInflight + 1) * partSize. Small
 * objects (less than one part) are written with a single PutObject.
 */
@Internal
public final class S3MultipartOutputStream extends OutputStream {
    private static final Logger LOG = LoggerFactory.getLogger(S3MultipartOutputStream.class);

    private final S3Client s3;
    private final ExecutorService pool;
    private final String bucket;
    private final String key;
    private final int partSize;
    private final Semaphore inflight;

    private byte[] current;
    private int pos;
    private String uploadId;
    private int nextPart = 1;
    private final List<Future<CompletedPart>> parts = new ArrayList<>();
    private long totalBytes;
    private boolean closed;

    public S3MultipartOutputStream(
            S3Client s3,
            ExecutorService pool,
            String bucket,
            String key,
            int partSize,
            int maxInflight) {
        this.s3 = s3;
        this.pool = pool;
        this.bucket = bucket;
        this.key = key;
        this.partSize = partSize;
        this.inflight = new Semaphore(maxInflight);
        this.current = new byte[partSize];
    }

    @Override
    public void write(int b) throws IOException {
        if (pos == partSize) {
            flushPart();
        }
        current[pos++] = (byte) b;
        totalBytes++;
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        while (len > 0) {
            if (pos == partSize) {
                flushPart();
            }
            int n = Math.min(len, partSize - pos);
            System.arraycopy(b, off, current, pos, n);
            pos += n;
            off += n;
            len -= n;
            totalBytes += n;
        }
    }

    private void flushPart() throws IOException {
        checkFailures();
        if (uploadId == null) {
            uploadId =
                    s3.createMultipartUpload(
                                    CreateMultipartUploadRequest.builder()
                                            .bucket(bucket)
                                            .key(key)
                                            .build())
                            .uploadId();
        }
        final byte[] data = current;
        final int len = pos;
        final int partNo = nextPart++;
        try {
            inflight.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("interrupted while waiting for S3 upload slot", e);
        }
        parts.add(
                pool.submit(
                        () -> {
                            try {
                                String etag =
                                        s3.uploadPart(
                                                        UploadPartRequest.builder()
                                                                .bucket(bucket)
                                                                .key(key)
                                                                .uploadId(uploadId)
                                                                .partNumber(partNo)
                                                                .build(),
                                                        RequestBody.fromBytes(
                                                                len == data.length
                                                                        ? data
                                                                        : java.util.Arrays.copyOf(
                                                                                data, len)))
                                                .eTag();
                                return CompletedPart.builder()
                                        .partNumber(partNo)
                                        .eTag(etag)
                                        .build();
                            } finally {
                                inflight.release();
                            }
                        }));
        current = new byte[partSize];
        pos = 0;
    }

    private void checkFailures() throws IOException {
        for (Future<CompletedPart> f : parts) {
            if (f.isDone()) {
                try {
                    f.get();
                } catch (ExecutionException e) {
                    throw new IOException(
                            "S3 part upload failed for s3://" + bucket + "/" + key, e.getCause());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
            }
        }
    }

    /** Completes the upload. The object is visible in S3 when this returns. */
    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (uploadId == null) {
                s3.putObject(
                        PutObjectRequest.builder().bucket(bucket).key(key).build(),
                        RequestBody.fromBytes(java.util.Arrays.copyOf(current, pos)));
            } else {
                if (pos > 0) {
                    closed = false;
                    flushPart();
                    closed = true;
                }
                List<CompletedPart> done = new ArrayList<>(parts.size());
                for (Future<CompletedPart> f : parts) {
                    done.add(f.get());
                }
                done.sort(Comparator.comparingInt(CompletedPart::partNumber));
                s3.completeMultipartUpload(
                        CompleteMultipartUploadRequest.builder()
                                .bucket(bucket)
                                .key(key)
                                .uploadId(uploadId)
                                .multipartUpload(
                                        CompletedMultipartUpload.builder().parts(done).build())
                                .build());
            }
        } catch (ExecutionException e) {
            abort();
            throw new IOException("S3 upload failed for s3://" + bucket + "/" + key, e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            abort();
            throw new IOException(e);
        } catch (RuntimeException e) {
            abort();
            throw new IOException("S3 upload failed for s3://" + bucket + "/" + key, e);
        } finally {
            current = null;
        }
    }

    /** Best-effort abort of an unfinished multipart upload (no orphan parts are left behind). */
    public void abort() {
        closed = true;
        current = null;
        for (Future<CompletedPart> f : parts) {
            f.cancel(true);
        }
        if (uploadId != null) {
            try {
                s3.abortMultipartUpload(
                        AbortMultipartUploadRequest.builder()
                                .bucket(bucket)
                                .key(key)
                                .uploadId(uploadId)
                                .build());
            } catch (RuntimeException e) {
                LOG.warn(
                        "failed to abort multipart upload {} for s3://{}/{}",
                        uploadId,
                        bucket,
                        key,
                        e);
            }
        }
    }

    public long getTotalBytes() {
        return totalBytes;
    }
}
