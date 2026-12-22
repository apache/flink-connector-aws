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
import org.apache.flink.connector.redshift.sink.RedshiftSinkConfig;

import java.io.Serializable;

/**
 * One target table of a (multi-table) Redshift sink: its config and the column names in row order.
 */
@Internal
public final class SinkTarget implements Serializable {
    private static final long serialVersionUID = 1L;

    public final RedshiftSinkConfig config;
    public final String[] columns;

    public SinkTarget(RedshiftSinkConfig config, String[] columns) {
        this.config = config;
        this.columns = columns.clone();
    }
}
