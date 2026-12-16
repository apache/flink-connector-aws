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

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.serialization.SerializerConfigImpl;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.types.RowKind;
import org.apache.flink.util.Collector;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.kinesis.model.Record;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.apache.flink.connector.kinesis.source.util.TestUtil.STREAM_ARN;
import static org.apache.flink.connector.kinesis.table.RowMetadata.SequenceNumber;
import static org.apache.flink.connector.kinesis.table.RowMetadata.ShardId;
import static org.apache.flink.connector.kinesis.table.RowMetadata.Timestamp;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/** Tests for {@link KinesisRowDataDeserializationSchema}. */
class KinesisRowDataDeserializationSchemaTest {
    private static final String SHARD_ID = "shardId-000000000001";
    private static final String SEQUENCE_NUMBER =
            "49657459906860240192543666722136234225615782685300604930";
    private static final Instant ARRIVAL_TIME = Instant.parse("2024-11-07T13:28:00.123Z");
    private static final Record RECORD =
            Record.builder()
                    .data(SdkBytes.fromUtf8String("payload"))
                    .approximateArrivalTimestamp(ARRIVAL_TIME)
                    .sequenceNumber(SEQUENCE_NUMBER)
                    .build();
    private static final TypeInformation<RowData> PRODUCED_TYPE =
            InternalTypeInfo.of(DataTypes.ROW(DataTypes.STRING()).getLogicalType());

    @SuppressWarnings("unchecked")
    private final DeserializationSchema<RowData> physicalSchema = mock(DeserializationSchema.class);

    @ParameterizedTest
    @MethodSource("metadataFields")
    void testMetadataValuesAndOrder(List<RowMetadata> requestedMetadata, Object[] expectedMetadata)
            throws Exception {
        GenericRowData physicalRow = GenericRowData.of(StringData.fromString("payload"), 42L);
        emitRows(physicalRow);
        KinesisRowDataDeserializationSchema schema = createSchema(requestedMetadata);
        List<RowData> output = new ArrayList<>();

        schema.deserialize(RECORD, STREAM_ARN, SHARD_ID, new ListCollector<>(output));

        assertThat(output).hasSize(1);
        RowData row = output.get(0);
        assertThat(row.getArity()).isEqualTo(2 + expectedMetadata.length);
        assertThat(row.getString(0)).isEqualTo(StringData.fromString("payload"));
        assertThat(row.getLong(1)).isEqualTo(42L);
        for (int i = 0; i < requestedMetadata.size(); i++) {
            Object actualValue =
                    RowData.createFieldGetter(
                                    requestedMetadata.get(i).getDataType().getLogicalType(), 2 + i)
                            .getFieldOrNull(row);
            assertThat(actualValue).isEqualTo(expectedMetadata[i]);
        }
    }

    private static Stream<Arguments> metadataFields() {
        StringData shardId = StringData.fromString(SHARD_ID);
        StringData sequenceNumber = StringData.fromString(SEQUENCE_NUMBER);
        TimestampData timestamp = TimestampData.fromEpochMillis(ARRIVAL_TIME.toEpochMilli());
        return Stream.of(
                Arguments.of(Collections.emptyList(), new Object[0]),
                Arguments.of(Collections.singletonList(Timestamp), new Object[] {timestamp}),
                Arguments.of(Collections.singletonList(ShardId), new Object[] {shardId}),
                Arguments.of(
                        Collections.singletonList(SequenceNumber), new Object[] {sequenceNumber}),
                Arguments.of(
                        Arrays.asList(Timestamp, SequenceNumber, ShardId),
                        new Object[] {timestamp, sequenceNumber, shardId}),
                Arguments.of(
                        Arrays.asList(ShardId, Timestamp, SequenceNumber),
                        new Object[] {shardId, timestamp, sequenceNumber}),
                Arguments.of(
                        Arrays.asList(SequenceNumber, ShardId),
                        new Object[] {sequenceNumber, shardId}));
    }

    @ParameterizedTest
    @EnumSource(RowKind.class)
    void testPreservesRowKindForMultipleRows(RowKind rowKind) throws Exception {
        emitRows(GenericRowData.ofKind(rowKind, 1L), GenericRowData.ofKind(rowKind, 2L));
        KinesisRowDataDeserializationSchema schema =
                createSchema(Arrays.asList(ShardId, Timestamp));
        List<RowData> output = new ArrayList<>();

        schema.deserialize(RECORD, STREAM_ARN, SHARD_ID, new ListCollector<>(output));

        assertThat(output).hasSize(2);
        assertThat(output).extracting(RowData::getRowKind).containsOnly(rowKind);
        assertThat(output).extracting(row -> row.getLong(0)).containsExactly(1L, 2L);
        for (RowData row : output) {
            assertThat(row.getString(1)).isEqualTo(StringData.fromString(SHARD_ID));
            assertThat(row.getTimestamp(2, 3))
                    .isEqualTo(TimestampData.fromEpochMillis(ARRIVAL_TIME.toEpochMilli()));
        }
    }

    @Test
    void testSkipsNullRows() throws Exception {
        emitRows((RowData) null);
        List<RowData> output = new ArrayList<>();

        createSchema(Collections.singletonList(ShardId))
                .deserialize(RECORD, STREAM_ARN, SHARD_ID, new ListCollector<>(output));

        assertThat(output).isEmpty();
    }

    @Test
    void testDoesNotEmitRowsForFilteredRecord() throws Exception {
        emitRows();
        List<RowData> output = new ArrayList<>();

        createSchema(Collections.singletonList(ShardId))
                .deserialize(RECORD, STREAM_ARN, SHARD_ID, new ListCollector<>(output));

        assertThat(output).isEmpty();
    }

    @Test
    void testMetadataFromConsecutiveRecords() throws Exception {
        emitRows(GenericRowData.of(42L));
        KinesisRowDataDeserializationSchema schema =
                createSchema(Arrays.asList(ShardId, SequenceNumber, Timestamp));
        List<RowData> output = new ArrayList<>();
        Record secondRecord =
                RECORD.toBuilder()
                        .sequenceNumber("12345")
                        .approximateArrivalTimestamp(ARRIVAL_TIME.plusSeconds(1))
                        .build();

        schema.deserialize(RECORD, STREAM_ARN, SHARD_ID, new ListCollector<>(output));
        schema.deserialize(secondRecord, STREAM_ARN, "another-shard", new ListCollector<>(output));

        assertThat(output).hasSize(2);
        assertThat(output.get(0).getString(1)).isEqualTo(StringData.fromString(SHARD_ID));
        assertThat(output.get(0).getString(2)).isEqualTo(StringData.fromString(SEQUENCE_NUMBER));
        assertThat(output.get(0).getTimestamp(3, 3))
                .isEqualTo(TimestampData.fromEpochMillis(ARRIVAL_TIME.toEpochMilli()));
        assertThat(output.get(1).getString(1)).isEqualTo(StringData.fromString("another-shard"));
        assertThat(output.get(1).getString(2)).isEqualTo(StringData.fromString("12345"));
        assertThat(output.get(1).getTimestamp(3, 3))
                .isEqualTo(
                        TimestampData.fromEpochMillis(ARRIVAL_TIME.plusSeconds(1).toEpochMilli()));
    }

    @Test
    void testOpenDelegatesToPhysicalSchema() throws Exception {
        DeserializationSchema.InitializationContext context =
                mock(DeserializationSchema.InitializationContext.class);

        createSchema(Collections.singletonList(Timestamp)).open(context);

        verify(physicalSchema).open(context);
    }

    @Test
    void testMetadataRowSerialization() throws Exception {
        emitRows(
                GenericRowData.ofKind(RowKind.UPDATE_AFTER, StringData.fromString("payload"), 42L));
        TypeInformation<RowData> producedType =
                InternalTypeInfo.of(
                        DataTypes.ROW(
                                        DataTypes.STRING(),
                                        DataTypes.BIGINT(),
                                        SequenceNumber.getDataType(),
                                        ShardId.getDataType(),
                                        Timestamp.getDataType())
                                .getLogicalType());
        KinesisRowDataDeserializationSchema schema =
                new KinesisRowDataDeserializationSchema(
                        physicalSchema,
                        producedType,
                        Arrays.asList(SequenceNumber, ShardId, Timestamp));
        List<RowData> output = new ArrayList<>();
        schema.deserialize(RECORD, STREAM_ARN, SHARD_ID, new ListCollector<>(output));

        TypeSerializer<RowData> serializer =
                schema.getProducedType().createSerializer(new SerializerConfigImpl());
        DataOutputSerializer serializedRow = new DataOutputSerializer(128);
        serializer.serialize(output.get(0), serializedRow);
        RowData restored =
                serializer.deserialize(new DataInputDeserializer(serializedRow.getCopyOfBuffer()));

        assertThat(restored.getArity()).isEqualTo(5);
        assertThat(restored.getRowKind()).isEqualTo(RowKind.UPDATE_AFTER);
        assertThat(restored.getString(0)).isEqualTo(StringData.fromString("payload"));
        assertThat(restored.getLong(1)).isEqualTo(42L);
        assertThat(restored.getString(2)).isEqualTo(StringData.fromString(SEQUENCE_NUMBER));
        assertThat(restored.getString(3)).isEqualTo(StringData.fromString(SHARD_ID));
        assertThat(restored.getTimestamp(4, 3))
                .isEqualTo(TimestampData.fromEpochMillis(ARRIVAL_TIME.toEpochMilli()));
    }

    @Test
    void testDeserializationFailureIsPropagated() throws Exception {
        IOException failure = new IOException("Invalid payload");
        doThrow(failure).when(physicalSchema).deserialize(any(byte[].class), any());

        assertThatThrownBy(
                        () ->
                                createSchema(Collections.singletonList(ShardId))
                                        .deserialize(
                                                RECORD,
                                                STREAM_ARN,
                                                SHARD_ID,
                                                new ListCollector<>(new ArrayList<>())))
                .isSameAs(failure);
    }

    private KinesisRowDataDeserializationSchema createSchema(List<RowMetadata> requestedMetadata) {
        return new KinesisRowDataDeserializationSchema(
                physicalSchema, PRODUCED_TYPE, requestedMetadata);
    }

    private void emitRows(RowData... rows) throws IOException {
        doAnswer(
                        invocation -> {
                            Collector<RowData> collector = invocation.getArgument(1);
                            for (RowData row : rows) {
                                collector.collect(row);
                            }
                            return null;
                        })
                .when(physicalSchema)
                .deserialize(eq(RECORD.data().asByteArray()), any());
    }
}
