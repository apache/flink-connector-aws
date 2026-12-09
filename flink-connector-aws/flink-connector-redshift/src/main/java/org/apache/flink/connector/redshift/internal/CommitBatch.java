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
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.util.Arrays;

/**
 * Files staged by one writer subtask between two checkpoints. Flink POJO (no Kryo): public no-arg
 * constructor, public fields of basic / array types.
 */
@Internal
public class CommitBatch {
    public static final TypeInformation<CommitBatch> TYPE = TypeInformation.of(CommitBatch.class);

    /** Globally unique id; the idempotency key recorded in the commit log. */
    public String batchId;

    /** Checkpoint id at which the writer sealed the batch (-1 for end of input). Informational. */
    public long checkpointId;

    public int subtask;
    public long rowCount;
    public String[] fileUris;
    public long[] fileRows;
    public long[] fileBytes;

    /** index of the target table within a multi-table sink (0 for a single-table sink). */
    public int target;

    public CommitBatch() {}

    public CommitBatch(
            String batchId,
            long checkpointId,
            int subtask,
            long rowCount,
            String[] fileUris,
            long[] fileRows,
            long[] fileBytes) {
        this.batchId = batchId;
        this.checkpointId = checkpointId;
        this.subtask = subtask;
        this.rowCount = rowCount;
        this.fileUris = fileUris;
        this.fileRows = fileRows;
        this.fileBytes = fileBytes;
    }

    public CommitBatch withTarget(int t) {
        this.target = t;
        return this;
    }

    public long totalBytes() {
        long s = 0;
        for (long b : fileBytes) {
            s += b;
        }
        return s;
    }

    @Override
    public String toString() {
        return "CommitBatch{"
                + batchId
                + ", cp="
                + checkpointId
                + ", target="
                + target
                + ", subtask="
                + subtask
                + ", rows="
                + rowCount
                + ", files="
                + Arrays.toString(fileUris)
                + "}";
    }
}
