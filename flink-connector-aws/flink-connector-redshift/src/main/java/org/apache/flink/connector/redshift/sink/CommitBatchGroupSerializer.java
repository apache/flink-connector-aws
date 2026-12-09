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
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Versioned serializer for {@link CommitBatchGroup} (the committable kept in committer state). */
@Internal
public final class CommitBatchGroupSerializer
        implements SimpleVersionedSerializer<CommitBatchGroup> {
    private static final int VERSION = 1;
    private final CommitBatchSerializer batchSerializer = new CommitBatchSerializer();

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(CommitBatchGroup g) throws IOException {
        DataOutputSerializer out = new DataOutputSerializer(1024);
        out.writeLong(g.checkpointId);
        out.writeInt(batchSerializer.getVersion());
        out.writeInt(g.batches.size());
        for (CommitBatch b : g.batches) {
            byte[] bytes = batchSerializer.serialize(b);
            out.writeInt(bytes.length);
            out.write(bytes);
        }
        return out.getCopyOfBuffer();
    }

    @Override
    public CommitBatchGroup deserialize(int version, byte[] bytes) throws IOException {
        if (version != VERSION) {
            throw new IOException("Unknown CommitBatchGroup serializer version " + version);
        }
        DataInputDeserializer in = new DataInputDeserializer(bytes);
        long cp = in.readLong();
        int batchVersion = in.readInt();
        int n = in.readInt();
        List<CommitBatch> batches = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            byte[] b = new byte[in.readInt()];
            in.readFully(b);
            batches.add(batchSerializer.deserialize(batchVersion, b));
        }
        return new CommitBatchGroup(cp, batches);
    }
}
