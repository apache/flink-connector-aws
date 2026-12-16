/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.kinesis.table;

import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kinesis.source.serialization.KinesisDeserializationSchema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.utils.JoinedRowData;
import org.apache.flink.util.Collector;

import software.amazon.awssdk.services.kinesis.model.Record;

import java.io.IOException;
import java.util.List;

/** Deserializes physical fields and appends the requested Kinesis metadata. */
@Internal
class KinesisRowDataDeserializationSchema implements KinesisDeserializationSchema<RowData> {
    private static final long serialVersionUID = 1L;

    private final DeserializationSchema<RowData> deserializationSchema;
    private final TypeInformation<RowData> producedTypeInfo;
    private final RowMetadata[] requestedMetadataFields;

    KinesisRowDataDeserializationSchema(
            DeserializationSchema<RowData> deserializationSchema,
            TypeInformation<RowData> producedTypeInfo,
            List<RowMetadata> requestedMetadataFields) {
        this.deserializationSchema = deserializationSchema;
        this.producedTypeInfo = producedTypeInfo;
        this.requestedMetadataFields = requestedMetadataFields.toArray(new RowMetadata[0]);
    }

    @Override
    public void open(DeserializationSchema.InitializationContext context) throws Exception {
        deserializationSchema.open(context);
    }

    @Override
    public void deserialize(Record record, String stream, String shardId, Collector<RowData> output)
            throws IOException {
        if (requestedMetadataFields.length == 0) {
            deserializationSchema.deserialize(record.data().asByteArray(), output);
            return;
        }

        GenericRowData metadata = new GenericRowData(requestedMetadataFields.length);
        for (int i = 0; i < requestedMetadataFields.length; i++) {
            metadata.setField(i, requestedMetadataFields[i].extractValue(record, shardId));
        }
        deserializationSchema.deserialize(
                record.data().asByteArray(),
                new Collector<RowData>() {
                    @Override
                    public void collect(RowData physicalRow) {
                        if (physicalRow != null) {
                            output.collect(
                                    new JoinedRowData(
                                            physicalRow.getRowKind(), physicalRow, metadata));
                        }
                    }

                    @Override
                    public void close() {}
                });
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return producedTypeInfo;
    }
}
