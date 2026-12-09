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

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.connector.sink2.CommittingSinkWriter;
import org.apache.flink.connector.redshift.internal.CommitBatch;
import org.apache.flink.connector.redshift.internal.StagingWriter;
import org.apache.flink.table.data.RowData;

import java.io.IOException;
import java.util.Collection;
import java.util.Collections;

/**
 * Sink V2 writer: stages rows to S3 while they arrive; {@link #prepareCommit()} (called by Flink
 * right before every checkpoint barrier and at end of input) seals the open file and hands the
 * files staged since the previous checkpoint over as one {@link CommitBatch}.
 */
@Internal
final class RedshiftSinkWriter implements CommittingSinkWriter<RowData, CommitBatch> {
    private final StagingWriter staging;
    private long sealSeq;

    RedshiftSinkWriter(StagingWriter staging) {
        this.staging = staging;
    }

    @Override
    public void write(RowData element, Context context) throws IOException {
        staging.write(element);
    }

    @Override
    public void flush(boolean endOfInput) {
        // nothing to do: files are sealed in prepareCommit(), which Flink calls right after flush()
    }

    @Override
    public Collection<CommitBatch> prepareCommit() throws IOException {
        // the Sink V2 writer does not learn the checkpoint id; the commit log records a per-writer
        // sequence
        CommitBatch b = staging.drain(sealSeq++);
        return b == null ? Collections.emptyList() : Collections.singletonList(b);
    }

    @Override
    public void close() {
        staging.close();
    }
}
