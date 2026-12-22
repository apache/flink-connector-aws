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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Phase 2: loads {@link CommitBatch}es of one or more target tables into Redshift exactly once, in
 * a single transaction (one Redshift commit, however many tables are involved):
 *
 * <pre>
 * BEGIN;
 *   SELECT batch_id FROM commit_log WHERE sink_id = ? AND batch_id IN (...);   -- skip done ones
 *   for every target table with batches:
 *     append:  COPY table FROM 's3://.../manifest' MANIFEST GZIP ...
 *     upsert:  CREATE TEMP TABLE stage_i ...; COPY stage_i ...; DELETE table USING stage_i;
 *              INSERT INTO table SELECT latest change per key; DROP stage_i
 *     pg_last_copy_count() must equal the staged row count, otherwise ROLLBACK
 *   INSERT INTO commit_log VALUES (...);              -- same transaction as the data
 * COMMIT;
 * </pre>
 *
 * <p>There is no explicit LOCK: Redshift's only LOCK mode (ACCESS EXCLUSIVE) would block every
 * reader of the commit log for the whole commit. Each sink (group) has its own log table, so
 * normally there is exactly one writer; if two committers of the same sink ever overlap,
 * serializable isolation aborts one of them (error 1023) and its retry skips the already committed
 * batches.
 */
@Internal
public class RedshiftCommitService implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(RedshiftCommitService.class);

    /** group-level settings: connection, sink id, commit log, retries, cleanup. */
    private final RedshiftSinkConfig config;

    private final TargetSql[] targets;
    private final S3Clients.Handle s3Handle;
    private final S3Client s3;
    private final ExecutorService cleaner;
    private Connection conn;

    /** test hook: throw after COMMIT succeeded (simulates crash before the state is updated). */
    public static volatile Runnable afterCommitHook;

    /**
     * test hook: runs after the data statements, before the commit-log INSERT (may throw anything).
     */
    public static volatile Runnable beforeCommitLogHook;

    /** Single target table. */
    public RedshiftCommitService(RedshiftSinkConfig config, String[] columns) {
        this(config, new SinkTarget[] {new SinkTarget(config, columns)});
    }

    /**
     * Several target tables committed together; {@code group} supplies the commit-level settings.
     */
    public RedshiftCommitService(RedshiftSinkConfig group, SinkTarget[] targets) {
        this.config = group;
        this.targets = new TargetSql[targets.length];
        for (int i = 0; i < targets.length; i++) {
            this.targets[i] = new TargetSql(targets[i], i);
        }
        this.s3Handle = S3Clients.create(group.getAwsProperties(), 16);
        this.s3 = s3Handle.s3;
        this.cleaner =
                Executors.newSingleThreadExecutor(
                        r -> {
                            Thread t = new Thread(r, "redshift-sink-cleanup");
                            t.setDaemon(true);
                            return t;
                        });
    }

    private Connection connection() throws SQLException {
        if (conn == null || conn.isClosed() || !conn.isValid(10)) {
            closeQuietly();
            conn = DriverManager.getConnection(config.getJdbcUrl(), config.getJdbcProperties());
            conn.setAutoCommit(true);
        }
        return conn;
    }

    public void ensureCommitLogTable() throws SQLException {
        try (Statement st = connection().createStatement()) {
            st.execute(
                    "CREATE TABLE IF NOT EXISTS "
                            + config.getCommitLogTable()
                            + " ("
                            + "sink_id VARCHAR(256) NOT NULL, batch_id CHAR(36) NOT NULL, checkpoint_id BIGINT, "
                            + "subtask INT, row_count BIGINT, file_count INT, staged_bytes BIGINT, "
                            + "committed_at TIMESTAMP DEFAULT SYSDATE) DISTSTYLE ALL SORTKEY(sink_id, committed_at)");
        }
    }

    /** Result of one commit. */
    public static final class Result {
        public final int batches;
        public final int skippedBatches;
        public final long rows;
        public final long millis;
        public final int tables;

        Result(int batches, int skipped, long rows, long millis, int tables) {
            this.batches = batches;
            this.skippedBatches = skipped;
            this.rows = rows;
            this.millis = millis;
            this.tables = tables;
        }
    }

    /** Commits with retries. Throws only when all retries are exhausted. */
    public Result commit(List<CommitBatch> batches) throws Exception {
        Exception last = null;
        for (int attempt = 0; attempt <= config.getCommitMaxRetries(); attempt++) {
            try {
                return commitOnce(batches);
            } catch (Exception e) {
                last = e;
                closeQuietly();
                if (Thread.currentThread().isInterrupted() || isInterruption(e)) {
                    // the operator is being cancelled: do not keep committing from a cancelled
                    // attempt
                    Thread.currentThread().interrupt();
                    throw new InterruptedException(
                            "Redshift commit interrupted (operator closing): " + e);
                }
                LOG.warn(
                        "Redshift commit attempt {}/{} failed",
                        attempt + 1,
                        config.getCommitMaxRetries() + 1,
                        e);
                if (attempt < config.getCommitMaxRetries()) {
                    Thread.sleep(
                            config.getCommitRetryBackoff().toMillis()
                                    * (1L << Math.min(attempt, 5)));
                }
            }
        }
        throw new Exception("Redshift commit failed after retries", last);
    }

    private static boolean isInterruption(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t instanceof InterruptedException
                    || (t.getMessage() != null && t.getMessage().startsWith("Interrupted"))) {
                return true;
            }
        }
        return false;
    }

    private Result commitOnce(List<CommitBatch> batches) throws Exception {
        long t0 = System.currentTimeMillis();
        Connection c = connection();
        c.setAutoCommit(false);
        List<String> cleanup = new ArrayList<>();
        boolean committed = false;
        try {
            Set<String> done = alreadyCommitted(c, batches);
            List<CommitBatch> todo = new ArrayList<>();
            Map<Integer, List<CommitBatch>> byTarget = new LinkedHashMap<>();
            for (CommitBatch b : batches) {
                if (!done.contains(b.batchId)) {
                    todo.add(b);
                    byTarget.computeIfAbsent(b.target, k -> new ArrayList<>()).add(b);
                }
            }
            long expectedTotal = 0;
            int files = 0;
            try (Statement st = c.createStatement()) {
                for (Map.Entry<Integer, List<CommitBatch>> e : byTarget.entrySet()) {
                    if (e.getKey() < 0 || e.getKey() >= targets.length) {
                        throw new IllegalStateException("batch for unknown target " + e.getKey());
                    }
                    TargetSql t = targets[e.getKey()];
                    long expected = 0;
                    List<String> fileUris = new ArrayList<>();
                    for (CommitBatch b : e.getValue()) {
                        expected += b.rowCount;
                        for (String f : b.fileUris) {
                            fileUris.add(f);
                        }
                    }
                    String manifest = writeManifest(t.cfg, fileUris);
                    cleanup.addAll(fileUris);
                    cleanup.add(manifest);
                    if (t.cfg.isUpsert()) {
                        st.execute(t.createStageSql());
                    }
                    st.execute(t.copySql(manifest));
                    try (ResultSet rs = st.executeQuery("SELECT pg_last_copy_count()")) {
                        rs.next();
                        long loaded = rs.getLong(1);
                        if (loaded != expected) {
                            throw new IllegalStateException(
                                    "COPY into "
                                            + t.cfg.getTableName()
                                            + " loaded "
                                            + loaded
                                            + " rows but "
                                            + expected
                                            + " were staged; rolling back (manifest "
                                            + manifest
                                            + ")");
                        }
                    }
                    if (t.cfg.isUpsert()) {
                        long u0 = System.currentTimeMillis();
                        int deleted = st.executeUpdate(t.deleteSql());
                        int inserted = st.executeUpdate(t.insertLatestSql());
                        st.execute("DROP TABLE " + t.stage);
                        LOG.info(
                                "Upsert into {}: {} changes -> {} rows deleted, {} rows inserted in {} ms",
                                t.cfg.getTableName(),
                                expected,
                                deleted,
                                inserted,
                                System.currentTimeMillis() - u0);
                    }
                    expectedTotal += expected;
                    files += fileUris.size();
                }
            }
            if (beforeCommitLogHook != null) {
                beforeCommitLogHook.run();
            }
            if (!todo.isEmpty()) {
                insertCommitLog(c, todo);
            }
            c.commit();
            committed = true;
            if (afterCommitHook != null) {
                afterCommitHook.run();
            }
            if (config.isCleanupStagedFiles()) {
                cleanupAsync(cleanup);
            }
            long ms = System.currentTimeMillis() - t0;
            LOG.info(
                    "Committed {} batches ({} already committed) into {} table(s), {} rows, {} files in {} ms",
                    todo.size(),
                    batches.size() - todo.size(),
                    byTarget.size(),
                    expectedTotal,
                    files,
                    ms);
            return new Result(
                    todo.size(), batches.size() - todo.size(), expectedTotal, ms, byTarget.size());
        } catch (Throwable e) {
            // Must catch Throwable, not only Exception: the transaction must never be left open on
            // a connection
            // that is reused or switched back to auto-commit. JDBC setAutoCommit(true) inside an
            // open transaction
            // COMMITS it, which would publish the data without its commit-log row (seen in testing
            // when an Error
            // escaped during job cancellation) and the batch would be loaded again after recovery.
            if (!committed) {
                try {
                    c.rollback();
                } catch (Throwable re) {
                    LOG.warn("rollback failed", re);
                }
                closeQuietly(); // discard the connection: an un-rolled-back transaction is aborted
                // on disconnect
            }
            throw e;
        } finally {
            if (committed && conn == c) {
                try {
                    c.setAutoCommit(true);
                } catch (SQLException ignore) {
                    // connection is reset on the next attempt
                }
            }
        }
    }

    private Set<String> alreadyCommitted(Connection c, List<CommitBatch> batches)
            throws SQLException {
        Set<String> out = new HashSet<>();
        final int chunk = 500;
        for (int i = 0; i < batches.size(); i += chunk) {
            List<CommitBatch> part = batches.subList(i, Math.min(batches.size(), i + chunk));
            StringBuilder sql =
                    new StringBuilder("SELECT batch_id FROM ")
                            .append(config.getCommitLogTable())
                            .append(" WHERE sink_id = ? AND batch_id IN (");
            for (int j = 0; j < part.size(); j++) {
                sql.append(j == 0 ? "?" : ",?");
            }
            sql.append(")");
            try (PreparedStatement ps = c.prepareStatement(sql.toString())) {
                ps.setString(1, config.getSinkId());
                for (int j = 0; j < part.size(); j++) {
                    ps.setString(j + 2, part.get(j).batchId);
                }
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(rs.getString(1).trim());
                    }
                }
            }
        }
        return out;
    }

    private void insertCommitLog(Connection c, List<CommitBatch> todo) throws SQLException {
        final int chunk = 200;
        for (int i = 0; i < todo.size(); i += chunk) {
            List<CommitBatch> part = todo.subList(i, Math.min(todo.size(), i + chunk));
            StringBuilder sql =
                    new StringBuilder("INSERT INTO ")
                            .append(config.getCommitLogTable())
                            .append(
                                    " (sink_id, batch_id, checkpoint_id, subtask, row_count, file_count, staged_bytes) VALUES ");
            for (int j = 0; j < part.size(); j++) {
                sql.append(j == 0 ? "(?,?,?,?,?,?,?)" : ",(?,?,?,?,?,?,?)");
            }
            try (PreparedStatement ps = c.prepareStatement(sql.toString())) {
                int k = 1;
                for (CommitBatch b : part) {
                    ps.setString(k++, config.getSinkId());
                    ps.setString(k++, b.batchId);
                    ps.setLong(k++, b.checkpointId);
                    ps.setInt(k++, b.subtask);
                    ps.setLong(k++, b.rowCount);
                    ps.setInt(k++, b.fileUris.length);
                    ps.setLong(k++, b.totalBytes());
                }
                ps.executeUpdate();
            }
        }
    }

    private static String q(String ident) {
        return '"' + ident.replace("\"", "\"\"") + '"';
    }

    /** SQL generation for one target table. */
    static final class TargetSql {
        final RedshiftSinkConfig cfg;
        final String[] columns;

        /**
         * session-local stage table (upsert mode); created and dropped inside the commit
         * transaction.
         */
        final String stage;

        TargetSql(SinkTarget t, int index) {
            this.cfg = t.config;
            this.columns = t.columns;
            this.stage = "flink_redshift_stage_" + index;
        }

        String columnList(String prefix) {
            StringBuilder cols = new StringBuilder();
            for (int i = 0; i < columns.length; i++) {
                if (i > 0) {
                    cols.append(", ");
                }
                cols.append(prefix).append(q(columns[i]));
            }
            return cols.toString();
        }

        String keyJoin(String left, String right) {
            StringBuilder sb = new StringBuilder();
            String[] pk = cfg.getPrimaryKey();
            for (int i = 0; i < pk.length; i++) {
                if (i > 0) {
                    sb.append(" AND ");
                }
                sb.append(left)
                        .append('.')
                        .append(q(pk[i]))
                        .append(" = ")
                        .append(right)
                        .append('.')
                        .append(q(pk[i]));
            }
            return sb.toString();
        }

        String createStageSql() {
            // CTAS keeps the target's column types; DISTKEY on the first key column co-locates the
            // join
            return "CREATE TEMP TABLE "
                    + stage
                    + " DISTKEY("
                    + q(cfg.getPrimaryKey()[0])
                    + ") AS SELECT "
                    + columnList("t.")
                    + ", CAST(NULL AS CHAR(1)) AS __op, CAST(NULL AS BIGINT) AS __run, "
                    + "CAST(NULL AS BIGINT) AS __seq FROM "
                    + cfg.getTableName()
                    + " t WHERE 1 = 0";
        }

        String deleteSql() {
            return "DELETE FROM "
                    + cfg.getTableName()
                    + " USING "
                    + stage
                    + " WHERE "
                    + keyJoin(cfg.getTableName(), stage);
        }

        String insertLatestSql() {
            StringBuilder part = new StringBuilder();
            for (String k : cfg.getPrimaryKey()) {
                if (part.length() > 0) {
                    part.append(", ");
                }
                part.append(q(k));
            }
            return "INSERT INTO "
                    + cfg.getTableName()
                    + " ("
                    + columnList("")
                    + ") SELECT "
                    + columnList("")
                    + " FROM (SELECT "
                    + columnList("")
                    + ", __op, ROW_NUMBER() OVER (PARTITION BY "
                    + part
                    + " ORDER BY __run DESC, __seq DESC) AS __rn FROM "
                    + stage
                    + ") WHERE __rn = 1 AND __op = 'U'";
        }

        String copySql(String manifestUri) {
            String cols = columnList("") + (cfg.isUpsert() ? ", __op, __run, __seq" : "");
            String role =
                    "default".equalsIgnoreCase(cfg.getIamRole())
                            ? "IAM_ROLE default"
                            : "IAM_ROLE '" + cfg.getIamRole() + "'";
            String into = cfg.isUpsert() ? stage : cfg.getTableName();
            return "COPY "
                    + into
                    + " ("
                    + cols
                    + ") FROM '"
                    + manifestUri
                    + "' "
                    + role
                    + " MANIFEST GZIP "
                    + RowEncoder.COPY_FORMAT_OPTIONS
                    + " MAXERROR 0 COMPUPDATE OFF STATUPDATE OFF"
                    + (stagingRegion(cfg) != null ? " REGION '" + stagingRegion(cfg) + "'" : "")
                    + (cfg.getCopyExtraOptions().isEmpty() ? "" : " " + cfg.getCopyExtraOptions());
        }
    }

    // kept for the existing single-target tests / callers
    String copySql(String manifestUri) {
        return targets[0].copySql(manifestUri);
    }

    String createStageSql() {
        return targets[0].createStageSql();
    }

    String deleteSql() {
        return targets[0].deleteSql();
    }

    String insertLatestSql() {
        return targets[0].insertLatestSql();
    }

    private String writeManifest(RedshiftSinkConfig cfg, List<String> files) {
        StringBuilder json = new StringBuilder("{\"entries\":[");
        for (int i = 0; i < files.size(); i++) {
            if (i > 0) {
                json.append(',');
            }
            json.append("{\"url\":\"").append(files.get(i)).append("\",\"mandatory\":true}");
        }
        json.append("]}");
        String prefix = cfg.getStagingPrefix().isEmpty() ? "" : cfg.getStagingPrefix() + "/";
        String key =
                prefix
                        + "manifests/"
                        + StagingWriter.sanitize(cfg.getSinkId())
                        + "/"
                        + UUID.randomUUID()
                        + ".manifest";
        s3.putObject(
                PutObjectRequest.builder().bucket(cfg.getStagingBucket()).key(key).build(),
                RequestBody.fromString(json.toString(), StandardCharsets.UTF_8));
        return "s3://" + cfg.getStagingBucket() + "/" + key;
    }

    private void cleanupAsync(List<String> uris) {
        if (uris.isEmpty()) {
            return;
        }
        Map<String, List<ObjectIdentifier>> byBucket = new LinkedHashMap<>();
        for (String u : uris) {
            String rest = u.substring(5);
            int slash = rest.indexOf('/');
            byBucket.computeIfAbsent(rest.substring(0, slash), k -> new ArrayList<>())
                    .add(ObjectIdentifier.builder().key(rest.substring(slash + 1)).build());
        }
        cleaner.submit(
                () -> {
                    try {
                        for (Map.Entry<String, List<ObjectIdentifier>> e : byBucket.entrySet()) {
                            List<ObjectIdentifier> ids = e.getValue();
                            for (int i = 0; i < ids.size(); i += 1000) {
                                s3.deleteObjects(
                                        DeleteObjectsRequest.builder()
                                                .bucket(e.getKey())
                                                .delete(
                                                        Delete.builder()
                                                                .objects(
                                                                        ids.subList(
                                                                                i,
                                                                                Math.min(
                                                                                        ids.size(),
                                                                                        i + 1000)))
                                                                .quiet(true)
                                                                .build())
                                                .build());
                            }
                        }
                    } catch (RuntimeException ex) {
                        LOG.warn(
                                "failed to delete committed staging files (safe to ignore; data is committed)",
                                ex);
                    }
                });
    }

    private void closeQuietly() {
        if (conn != null) {
            try {
                conn.close();
            } catch (SQLException ignore) {
                // ignore
            }
            conn = null;
        }
    }

    @Override
    public void close() {
        closeQuietly();
        cleaner.shutdown();
        s3Handle.close();
    }

    private static String stagingRegion(RedshiftSinkConfig cfg) {
        String r =
                cfg.getAwsProperties()
                        .getProperty(
                                org.apache.flink.connector.aws.config.AWSConfigConstants
                                        .AWS_REGION);
        return r == null || r.isEmpty() ? null : r;
    }
}
