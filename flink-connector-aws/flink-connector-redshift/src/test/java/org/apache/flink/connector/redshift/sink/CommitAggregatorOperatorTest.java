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

import org.apache.flink.connector.redshift.internal.CommitBatch;
import org.apache.flink.streaming.api.connector.sink2.CommittableMessage;
import org.apache.flink.streaming.api.connector.sink2.CommittableSummary;
import org.apache.flink.streaming.api.connector.sink2.CommittableWithLineage;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/** One committable group per checkpoint, emitted before the barrier, for all writer subtasks. */
class CommitAggregatorOperatorTest {

    private static CommitBatch batch(String id, int subtask, long rows) {
        return new CommitBatch(
                id,
                0,
                subtask,
                rows,
                new String[] {"s3://b/" + id},
                new long[] {rows},
                new long[] {1});
    }

    private static void send(
            OneInputStreamOperatorTestHarness<
                            CommittableMessage<CommitBatch>, CommittableMessage<CommitBatchGroup>>
                    h,
            long cp,
            int subtask,
            CommitBatch... batches)
            throws Exception {
        h.processElement(
                new StreamRecord<>(new CommittableSummary<>(subtask, 2, cp, batches.length, 0)));
        for (CommitBatch b : batches) {
            h.processElement(new StreamRecord<>(new CommittableWithLineage<>(b, cp, subtask)));
        }
    }

    @SuppressWarnings("unchecked")
    private static List<CommitBatchGroup> groups(java.util.Collection<?> out) {
        return out.stream()
                .filter(o -> o instanceof StreamRecord)
                .map(o -> ((StreamRecord<CommittableMessage<CommitBatchGroup>>) o).getValue())
                .filter(m -> m instanceof CommittableWithLineage)
                .map(m -> ((CommittableWithLineage<CommitBatchGroup>) m).getCommittable())
                .collect(Collectors.toList());
    }

    @Test
    void groupsPerCheckpointBeforeBarrierAndAtEndOfInput() throws Exception {
        try (OneInputStreamOperatorTestHarness<
                        CommittableMessage<CommitBatch>, CommittableMessage<CommitBatchGroup>>
                h = new OneInputStreamOperatorTestHarness<>(new CommitAggregatorOperator())) {
            h.open();
            send(h, 1, 0, batch("a", 0, 10));
            send(h, 1, 1, batch("b", 1, 20));
            send(h, 2, 0, batch("c", 0, 5)); // already for the next checkpoint
            assertThat(groups(h.getOutput())).isEmpty();

            h.prepareSnapshotPreBarrier(1);
            List<CommitBatchGroup> g = groups(h.getOutput());
            assertThat(g).hasSize(1);
            assertThat(g.get(0).checkpointId).isEqualTo(1);
            assertThat(g.get(0).batches).extracting(b -> b.batchId).containsExactly("a", "b");

            // the summary announces exactly one committable of the single aggregator subtask
            CommittableSummary<?> summary =
                    (CommittableSummary<?>)
                            ((StreamRecord<?>)
                                            h.getOutput().stream()
                                                    .filter(o -> o instanceof StreamRecord)
                                                    .findFirst()
                                                    .get())
                                    .getValue();
            assertThat(summary.getSubtaskId()).isZero();
            assertThat(summary.getNumberOfSubtasks()).isEqualTo(1);
            assertThat(summary.getNumberOfCommittables()).isEqualTo(1);

            h.getOutput().clear();
            h.endInput();
            g = groups(h.getOutput());
            assertThat(g).hasSize(1);
            assertThat(g.get(0).checkpointId).isEqualTo(2);
            assertThat(g.get(0).batches).extracting(b -> b.batchId).containsExactly("c");
        }
    }

    @Test
    void emptyCheckpointEmitsNothing() throws Exception {
        try (OneInputStreamOperatorTestHarness<
                        CommittableMessage<CommitBatch>, CommittableMessage<CommitBatchGroup>>
                h = new OneInputStreamOperatorTestHarness<>(new CommitAggregatorOperator())) {
            h.open();
            h.processElement(new StreamRecord<>(new CommittableSummary<>(0, 1, 1, 0, 0)));
            h.prepareSnapshotPreBarrier(1);
            assertThat(h.getOutput()).noneMatch(o -> o instanceof StreamRecord);
        }
    }
}
