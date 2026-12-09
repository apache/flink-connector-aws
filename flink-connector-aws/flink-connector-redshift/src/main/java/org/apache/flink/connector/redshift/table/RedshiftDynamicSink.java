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

package org.apache.flink.connector.redshift.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.connector.redshift.sink.RedshiftSink;
import org.apache.flink.connector.redshift.sink.RedshiftSinkConfig;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.sink.DynamicTableSink;
import org.apache.flink.table.connector.sink.SinkV2Provider;
import org.apache.flink.table.types.logical.RowType;

/** Table sink of the {@code redshift} connector: append-only, or upsert with a PRIMARY KEY. */
@Internal
public final class RedshiftDynamicSink implements DynamicTableSink {
    private final RedshiftSinkConfig config;
    private final RowType rowType;
    private final int parallelism;

    RedshiftDynamicSink(RedshiftSinkConfig config, RowType rowType, int parallelism) {
        this.config = config;
        this.rowType = rowType;
        this.parallelism = parallelism;
    }

    @Override
    public ChangelogMode getChangelogMode(ChangelogMode requestedMode) {
        return config.isUpsert() ? ChangelogMode.upsert() : ChangelogMode.insertOnly();
    }

    @Override
    public SinkRuntimeProvider getSinkRuntimeProvider(Context context) {
        RedshiftSink sink = new RedshiftSink(rowType, config);
        return parallelism > 0 ? SinkV2Provider.of(sink, parallelism) : SinkV2Provider.of(sink);
    }

    @org.apache.flink.annotation.VisibleForTesting
    RedshiftSinkConfig getConfig() {
        return config;
    }

    @org.apache.flink.annotation.VisibleForTesting
    int getParallelism() {
        return parallelism;
    }

    @Override
    public DynamicTableSink copy() {
        return new RedshiftDynamicSink(config, rowType, parallelism);
    }

    @Override
    public String asSummaryString() {
        return "Redshift";
    }
}
