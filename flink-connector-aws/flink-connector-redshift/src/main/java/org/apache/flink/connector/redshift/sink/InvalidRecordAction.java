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

/** What the writer does with a record that cannot be loaded exactly. */
@org.apache.flink.annotation.PublicEvolving
public enum InvalidRecordAction {
    /** Fail the job (default): nothing is ever silently dropped or altered. */
    FAIL,
    /** Drop the record; counted in the redshiftInvalidRecords metric and logged (rate limited). */
    SKIP,
    /**
     * Write the record and the reason as JSON lines to {@code <staging>/dlq/...}; counted in the
     * metric.
     */
    DLQ
}
