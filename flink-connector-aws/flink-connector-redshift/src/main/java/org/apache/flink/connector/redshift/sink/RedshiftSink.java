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
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.api.connector.sink2.CommitterInitContext;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.SupportsCommitter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.connector.redshift.internal.CommitBatch;
import org.apache.flink.connector.redshift.internal.PrimaryKeySelector;
import org.apache.flink.connector.redshift.internal.RowEncoder;
import org.apache.flink.connector.redshift.internal.SinkTarget;
import org.apache.flink.connector.redshift.internal.StagingWriter;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessageTypeInfo;
import org.apache.flink.streaming.api.connector.sink2.SupportsPreCommitTopology;
import org.apache.flink.streaming.api.connector.sink2.SupportsPreWriteTopology;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.RowType;

/**
 * Exactly-once sink into an Amazon Redshift table: rows are staged as gzip text files in S3 and
 * loaded with {@code COPY}, one Redshift transaction per completed checkpoint.
 *
 * <pre>
 *  [pre-write]   keyBy(primary key)                (upsert only: all changes of a key in one writer)
 *  writer        RedshiftSinkWriter        x N     stage files to S3; prepareCommit() at the barrier
 *  [pre-commit]  CommitAggregatorOperator  x 1     one CommitBatchGroup per checkpoint, to committer #0
 *  committer     RedshiftCommitter         x N     only subtask 0 receives data: one transaction per
 *                                                  checkpoint, in order: COPY [+ DELETE / INSERT for
 *                                                  upsert] + commit-log rows
 * </pre>
 *
 * <p>The commit log (written in the same transaction as the data) makes re-commits after a restore
 * idempotent. A post-commit global committer is deliberately not used: committables that the
 * committer emits on the final checkpoint of a bounded job reach a downstream operator that has
 * already finished and are dropped, so the last batch would never be committed.
 */
@PublicEvolving
public final class RedshiftSink
        implements Sink<RowData>,
                SupportsCommitter<CommitBatchGroup>,
                SupportsPreWriteTopology<RowData>,
                SupportsPreCommitTopology<CommitBatch, CommitBatchGroup> {
    private static final long serialVersionUID = 1L;

    private final RedshiftSinkConfig config;
    private final String[] columns;
    private final LogicalType[] types;
    private final RowEncoder encoder;

    public RedshiftSink(RowType rowType, RedshiftSinkConfig config) {
        this.config = config;
        this.columns = rowType.getFieldNames().toArray(new String[0]);
        this.types = rowType.getChildren().toArray(new LogicalType[0]);
        this.encoder = new RowEncoder(columns, types);
        if (config.isUpsert()) {
            StagingWriter.keyPositions(
                    columns, config.getPrimaryKey()); // validates the key columns
        }
    }

    @Override
    public SinkWriter<RowData> createWriter(WriterInitContext context) {
        return new RedshiftSinkWriter(
                new StagingWriter(
                        config,
                        encoder,
                        0,
                        context.getTaskInfo().getIndexOfThisSubtask(),
                        context.metricGroup()));
    }

    @Override
    public Committer<CommitBatchGroup> createCommitter(CommitterInitContext context) {
        return new RedshiftCommitter(config, new SinkTarget[] {new SinkTarget(config, columns)});
    }

    @Override
    public SimpleVersionedSerializer<CommitBatchGroup> getCommittableSerializer() {
        return new CommitBatchGroupSerializer();
    }

    @Override
    public SimpleVersionedSerializer<CommitBatch> getWriteResultSerializer() {
        return new CommitBatchSerializer();
    }

    @Override
    public DataStream<RowData> addPreWriteTopology(DataStream<RowData> input) {
        if (!config.isUpsert()) {
            return input;
        }
        int[] kp = StagingWriter.keyPositions(columns, config.getPrimaryKey());
        return input.keyBy(new PrimaryKeySelector(kp, types));
    }

    @Override
    public DataStream<CommittableMessage<CommitBatchGroup>> addPreCommitTopology(
            DataStream<CommittableMessage<CommitBatch>> writeResults) {
        return writeResults
                .global()
                .transform(
                        "Redshift Commit Aggregator",
                        CommittableMessageTypeInfo.of(CommitBatchGroupSerializer::new),
                        new CommitAggregatorOperator())
                .setParallelism(1)
                .setMaxParallelism(1)
                .global(); // every group goes to committer subtask 0: one transaction per
        // checkpoint
    }
}
