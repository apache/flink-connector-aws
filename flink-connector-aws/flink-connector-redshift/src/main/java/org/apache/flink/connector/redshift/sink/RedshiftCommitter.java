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
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.connector.redshift.internal.CommitBatch;
import org.apache.flink.connector.redshift.internal.RedshiftCommitService;
import org.apache.flink.connector.redshift.internal.SinkTarget;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * Sink V2 committer. Only committer subtask 0 receives committables (one {@link CommitBatchGroup}
 * per checkpoint); Flink calls {@link #commit} after the checkpoint completed, once per checkpoint,
 * in checkpoint order. The group is loaded in ONE Redshift transaction together with its commit-log
 * rows ({@link RedshiftCommitService}). Committables stay in Flink's committer state until this
 * call returns; after a restore Flink hands them in again and the commit log skips what was already
 * committed, so the result is exactly-once.
 */
@Internal
final class RedshiftCommitter implements Committer<CommitBatchGroup> {
    private static final Logger LOG = LoggerFactory.getLogger(RedshiftCommitter.class);

    private final RedshiftSinkConfig config;
    private final SinkTarget[] targets;
    private RedshiftCommitService service;

    RedshiftCommitter(RedshiftSinkConfig config, SinkTarget[] targets) {
        this.config = config;
        this.targets = targets;
    }

    @Override
    public void commit(Collection<CommitRequest<CommitBatchGroup>> requests)
            throws IOException, InterruptedException {
        List<CommitBatch> batches = new ArrayList<>();
        for (CommitRequest<CommitBatchGroup> r : requests) {
            batches.addAll(r.getCommittable().batches);
        }
        if (batches.isEmpty()) {
            return;
        }
        try {
            if (service == null) {
                service = new RedshiftCommitService(config, targets);
                service.ensureCommitLogTable();
            }
            RedshiftCommitService.Result res = service.commit(batches); // retries internally
            LOG.debug(
                    "committed {} batches ({} already committed), {} rows in {} ms",
                    res.batches,
                    res.skippedBatches,
                    res.rows,
                    res.millis);
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            // fails the task; the committable is still in the committer state and is re-committed
            // after restore
            throw new IOException("Redshift commit failed", e);
        }
    }

    @Override
    public void close() {
        if (service != null) {
            service.close();
            service = null;
        }
    }
}
