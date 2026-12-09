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

/** Versioned serializer for {@link CommitBatch} committables (stored in committer state). */
@Internal
public final class CommitBatchSerializer implements SimpleVersionedSerializer<CommitBatch> {
    private static final int VERSION = 1;

    @Override
    public int getVersion() {
        return VERSION;
    }

    @Override
    public byte[] serialize(CommitBatch b) throws IOException {
        DataOutputSerializer out = new DataOutputSerializer(256);
        out.writeUTF(b.batchId);
        out.writeLong(b.checkpointId);
        out.writeInt(b.subtask);
        out.writeLong(b.rowCount);
        out.writeInt(b.target);
        out.writeInt(b.fileUris.length);
        for (int i = 0; i < b.fileUris.length; i++) {
            out.writeUTF(b.fileUris[i]);
            out.writeLong(b.fileRows[i]);
            out.writeLong(b.fileBytes[i]);
        }
        return out.getCopyOfBuffer();
    }

    @Override
    public CommitBatch deserialize(int version, byte[] bytes) throws IOException {
        if (version != VERSION) {
            throw new IOException("Unknown CommitBatch serializer version " + version);
        }
        DataInputDeserializer in = new DataInputDeserializer(bytes);
        String id = in.readUTF();
        long cp = in.readLong();
        int subtask = in.readInt();
        long rows = in.readLong();
        int target = in.readInt();
        int n = in.readInt();
        String[] uris = new String[n];
        long[] fileRows = new long[n];
        long[] fileBytes = new long[n];
        for (int i = 0; i < n; i++) {
            uris[i] = in.readUTF();
            fileRows[i] = in.readLong();
            fileBytes[i] = in.readLong();
        }
        return new CommitBatch(id, cp, subtask, rows, uris, fileRows, fileBytes).withTarget(target);
    }
}
