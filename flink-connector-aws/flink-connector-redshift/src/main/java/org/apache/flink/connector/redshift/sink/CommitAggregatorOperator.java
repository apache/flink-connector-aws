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
import org.apache.flink.connector.redshift.internal.CommitBatch;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableSummary;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.api.operators.BoundedOneInput;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Pre-commit topology operator (parallelism 1): collects the {@link CommitBatch}es of all writer
 * subtasks and, right before it forwards the checkpoint barrier, emits ONE {@link CommitBatchGroup}
 * per checkpoint. Its output goes to committer subtask 0 only ({@code global()}), so every
 * checkpoint is committed in one Redshift transaction and in checkpoint order.
 *
 * <p>Stateless: writers emit their batches before the barrier, so everything for checkpoint N has
 * arrived (and is emitted here) before this operator snapshots N; afterwards it is part of the
 * committer's state for N.
 */
@Internal
final class CommitAggregatorOperator
        extends AbstractStreamOperator<CommittableMessage<CommitBatchGroup>>
        implements OneInputStreamOperator<
                        CommittableMessage<CommitBatch>, CommittableMessage<CommitBatchGroup>>,
                BoundedOneInput {
    private static final long serialVersionUID = 1L;

    private transient TreeMap<Long, List<CommitBatch>> pending;

    @Override
    public void open() throws Exception {
        super.open();
        pending = new TreeMap<>();
    }

    @Override
    public void processElement(StreamRecord<CommittableMessage<CommitBatch>> element) {
        CommittableMessage<CommitBatch> m = element.getValue();
        if (m instanceof CommittableWithLineage) {
            CommitBatch b = ((CommittableWithLineage<CommitBatch>) m).getCommittable();
            pending.computeIfAbsent(m.getCheckpointIdOrEOI(), k -> new ArrayList<>()).add(b);
        } else if (!(m instanceof CommittableSummary)) {
            throw new IllegalStateException("unexpected committable message " + m);
        }
        // summaries are not needed: every batch announced by a writer arrives before its barrier
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        super.prepareSnapshotPreBarrier(checkpointId);
        emitUpTo(checkpointId);
    }

    @Override
    public void endInput() {
        emitUpTo(Long.MAX_VALUE);
    }

    private void emitUpTo(long checkpointId) {
        for (Iterator<Map.Entry<Long, List<CommitBatch>>> it =
                        pending.headMap(checkpointId, true).entrySet().iterator();
                it.hasNext(); ) {
            Map.Entry<Long, List<CommitBatch>> e = it.next();
            long cp = e.getKey();
            output.collect(new StreamRecord<>(new CommittableSummary<>(0, 1, cp, 1, 0)));
            output.collect(
                    new StreamRecord<>(
                            new CommittableWithLineage<>(
                                    new CommitBatchGroup(cp, e.getValue()), cp, 0)));
            it.remove();
        }
    }
}
