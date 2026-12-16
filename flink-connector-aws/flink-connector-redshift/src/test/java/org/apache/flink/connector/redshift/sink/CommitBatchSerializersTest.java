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

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Offline round-trip tests of the Sink V2 committable serializers (they define the checkpoint
 * format).
 */
class CommitBatchSerializersTest {
    private static CommitBatch batch(String id, int files) {
        String[] uris = new String[files];
        long[] rows = new long[files];
        long[] bytes = new long[files];
        for (int i = 0; i < files; i++) {
            uris[i] = "s3://bucket/prefix/data/2026-11-17/sink/" + id + "-" + i + ".gz";
            rows[i] = 1000L + i;
            bytes[i] = 1L << (20 + i);
        }
        return new CommitBatch(id, 42, 3, Arrays.stream(rows).sum(), uris, rows, bytes)
                .withTarget(0);
    }

    private static void assertSame(CommitBatch a, CommitBatch b) {
        assertThat(b.batchId).isEqualTo(a.batchId);
        assertThat(b.checkpointId).isEqualTo(a.checkpointId);
        assertThat(b.subtask).isEqualTo(a.subtask);
        assertThat(b.rowCount).isEqualTo(a.rowCount);
        assertThat(b.target).isEqualTo(a.target);
        assertThat(b.fileUris).isEqualTo(a.fileUris);
        assertThat(b.fileRows).isEqualTo(a.fileRows);
        assertThat(b.fileBytes).isEqualTo(a.fileBytes);
    }

    @Test
    void batchRoundTrip() throws Exception {
        CommitBatchSerializer s = new CommitBatchSerializer();
        for (int files : new int[] {0, 1, 7}) {
            CommitBatch b = batch("b" + files, files);
            assertSame(b, s.deserialize(s.getVersion(), s.serialize(b)));
        }
    }

    @Test
    void groupRoundTrip() throws Exception {
        CommitBatchGroupSerializer s = new CommitBatchGroupSerializer();
        CommitBatchGroup g =
                new CommitBatchGroup(
                        17, Arrays.asList(batch("a", 2), batch("b", 1), batch("c", 3)));
        CommitBatchGroup r = s.deserialize(s.getVersion(), s.serialize(g));
        assertThat(r.checkpointId).isEqualTo(17);
        assertThat(r.batches.size()).isEqualTo(3);
        for (int i = 0; i < 3; i++) {
            assertSame(g.batches.get(i), r.batches.get(i));
        }
        CommitBatchGroup empty =
                s.deserialize(
                        s.getVersion(), s.serialize(new CommitBatchGroup(1, Arrays.asList())));
        assertThat(empty.batches.size()).isEqualTo(0);
    }

    @Test
    void unknownVersionIsRejected() {
        assertThatThrownBy(() -> new CommitBatchGroupSerializer().deserialize(99, new byte[0]))
                .isInstanceOf(java.io.IOException.class);
        assertThatThrownBy(() -> new CommitBatchSerializer().deserialize(99, new byte[0]))
                .isInstanceOf(java.io.IOException.class);
    }
}
