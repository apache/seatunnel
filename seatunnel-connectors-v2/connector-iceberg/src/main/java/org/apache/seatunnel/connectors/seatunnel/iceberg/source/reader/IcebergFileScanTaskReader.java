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

package org.apache.seatunnel.connectors.seatunnel.iceberg.source.reader;

import org.apache.seatunnel.shade.com.google.common.collect.Sets;

import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.iceberg.data.IcebergInternalRecordWrapper;
import org.apache.seatunnel.connectors.seatunnel.iceberg.data.IcebergRecordProjection;
import org.apache.seatunnel.connectors.seatunnel.iceberg.exception.IcebergConnectorException;
import org.apache.seatunnel.connectors.seatunnel.iceberg.utils.HadoopStreamFileIO;
import org.apache.seatunnel.connectors.seatunnel.iceberg.utils.SchemaUtils;

import org.apache.avro.io.Decoder;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.data.BaseDeleteLoader;
import org.apache.iceberg.data.DeleteFilter;
import org.apache.iceberg.data.DeleteLoader;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.IdentityPartitionConverters;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.avro.DataReader;
import org.apache.iceberg.data.avro.PlannedDataReader;
import org.apache.iceberg.data.orc.GenericOrcReader;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.orc.ORC;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.apache.iceberg.util.PartitionUtil;
import org.apache.iceberg.util.StructLikeSet;
import org.apache.iceberg.util.StructLikeUtil;

import lombok.Builder;
import lombok.NonNull;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

import static org.apache.iceberg.data.parquet.GenericParquetReaders.buildReader;

@Builder
public class IcebergFileScanTaskReader implements Closeable {

    private final FileIO fileIO;
    private final Schema tableSchema;
    private final Schema projectedSchema;
    private final boolean caseSensitive;
    private final boolean reuseContainers;

    public CloseableIterator<Record> open(@NonNull FileScanTask task) {
        CloseableIterable<Record> iterable = icebergGenericRead(task);
        return iterable.iterator();
    }

    private CloseableIterable<Record> icebergGenericRead(FileScanTask task) {
        DeleteFilter<Record> deletes =
                new GenericDeleteFilter(fileIO, task, tableSchema, projectedSchema) {
                    private final IcebergInternalRecordWrapper wrapper =
                            new IcebergInternalRecordWrapper(requiredSchema().asStruct());

                    @Override
                    protected StructLike asStructLike(Record record) {
                        return wrapper.wrap(record);
                    }

                    @Override
                    protected InputFile loadInputFile(DeleteFile deleteFile) {
                        return parquetInputFile(
                                deleteFile.format(), super.loadInputFile(deleteFile));
                    }

                    @Override
                    protected DeleteLoader newDeleteLoader() {
                        return new BaseDeleteLoader(this::loadInputFile) {
                            @Override
                            public StructLikeSet loadEqualityDeletes(
                                    Iterable<DeleteFile> files, Schema projection) {
                                // Iceberg 1.10's generic loader does not normalize timestamp_ns
                                // equality keys. Keep its loader for every other key schema.
                                boolean hasNanos =
                                        TypeUtil.find(
                                                        projection,
                                                        type ->
                                                                type.typeId()
                                                                        == Type.TypeID
                                                                                .TIMESTAMP_NANO)
                                                != null;
                                if (!hasNanos) {
                                    return super.loadEqualityDeletes(files, projection);
                                }
                                StructLikeSet keys = StructLikeSet.create(projection.asStruct());
                                IcebergInternalRecordWrapper keyWrapper =
                                        new IcebergInternalRecordWrapper(projection.asStruct());
                                for (DeleteFile file : files) {
                                    try (CloseableIterable<Record> records =
                                            readFile(
                                                    file.format(),
                                                    loadInputFile(file),
                                                    projection,
                                                    Collections.emptyMap(),
                                                    0,
                                                    file.fileSizeInBytes(),
                                                    Expressions.alwaysTrue())) {
                                        for (Record record : records) {
                                            // Readers may reuse binary buffers between records.
                                            keys.add(
                                                    StructLikeUtil.copy(
                                                            keyWrapper.wrap(record.copy())));
                                        }
                                    } catch (IOException e) {
                                        throw new UncheckedIOException(
                                                "Failed to read Iceberg equality deletes", e);
                                    }
                                }
                                return keys;
                            }
                        };
                    }
                };
        Schema readSchema = deletes.requiredSchema();

        CloseableIterable<Record> records = openFile(task, readSchema);
        records = deletes.filter(records);
        records = applyResidual(records, readSchema, task.residual());

        if (!projectedSchema.sameSchema(readSchema)) {
            // filter metadata columns
            records =
                    CloseableIterable.transform(
                            records,
                            record ->
                                    new IcebergRecordProjection(
                                            record,
                                            readSchema.asStruct(),
                                            projectedSchema.asStruct()));
        }
        return records;
    }

    private CloseableIterable<Record> applyResidual(
            CloseableIterable<Record> records, Schema recordSchema, Expression residual) {
        if (residual != null && residual != Expressions.alwaysTrue()) {
            IcebergInternalRecordWrapper wrapper =
                    new IcebergInternalRecordWrapper(recordSchema.asStruct());
            Evaluator filter = new Evaluator(recordSchema.asStruct(), residual, caseSensitive);
            return CloseableIterable.filter(records, record -> filter.eval(wrapper.wrap(record)));
        }

        return records;
    }

    /** Parquet files are read through Iceberg's streams on old Hadoop, see HadoopStreamFileIO. */
    private static InputFile parquetInputFile(FileFormat format, InputFile file) {
        return format == FileFormat.PARQUET ? HadoopStreamFileIO.wrap(file) : file;
    }

    private CloseableIterable<Record> openFile(FileScanTask task, Schema fileProjection) {
        if (task.isDataTask()) {
            throw new IcebergConnectorException(
                    CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION, "Cannot read data task.");
        }
        FileFormat format = task.file().format();
        InputFile input =
                parquetInputFile(format, fileIO.newInputFile(task.file().path().toString()));
        Map<Integer, ?> partition =
                PartitionUtil.constantsMap(task, IcebergFileScanTaskReader::convertConstant);
        int sequenceFieldId = MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId();
        boolean projectsSequence = fileProjection.findField(sequenceFieldId) != null;
        Long dataSequence = task.file().dataSequenceNumber();
        if (projectsSequence) {
            // Iceberg 1.10 supplies the file sequence; lineage inherits the data sequence.
            Map<Integer, Object> lineageConstants = new HashMap<>(partition);
            lineageConstants.put(sequenceFieldId, dataSequence);
            partition = lineageConstants;
        }
        CloseableIterable<Record> records =
                readFile(
                        format,
                        input,
                        fileProjection,
                        partition,
                        task.start(),
                        task.length(),
                        task.residual());
        if (projectsSequence
                && format == FileFormat.PARQUET
                && task.file().firstRowId() == null
                && dataSequence != null) {
            // Match Iceberg's upgraded-table lineage rule: retained pre-v3 snapshots keep
            // null row IDs and inherit the data-file sequence when it is available.
            return CloseableIterable.transform(
                    records,
                    record -> {
                        record.setField(
                                MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.name(), dataSequence);
                        return record;
                    });
        }
        return records;
    }

    private CloseableIterable<Record> readFile(
            FileFormat format,
            InputFile input,
            Schema fileProjection,
            Map<Integer, ?> partition,
            long start,
            long length,
            Expression residual) {
        switch (format) {
            case AVRO:
                Avro.ReadBuilder avro =
                        Avro.read(input).project(fileProjection).split(start, length);
                if (SchemaUtils.projectsRowLineage(fileProjection)) {
                    // The resolving reader uses stored lineage values before file-level defaults.
                    avro.withNameMapping(MappingUtil.create(tableSchema))
                            .createResolvingReader(
                                    schema -> new AvroLineageReader(schema, partition));
                } else {
                    avro.createReaderFunc(
                            schema -> DataReader.create(fileProjection, schema, partition));
                }
                if (reuseContainers) {
                    avro.reuseContainers();
                }
                return avro.build();
            case PARQUET:
                Parquet.ReadBuilder parquet =
                        Parquet.read(input)
                                .caseSensitive(caseSensitive)
                                .project(fileProjection)
                                .createReaderFunc(
                                        fileSchema ->
                                                buildReader(fileProjection, fileSchema, partition))
                                .split(start, length)
                                .filter(residual);
                if (reuseContainers) {
                    parquet.reuseContainers();
                }
                return parquet.build();
            case ORC:
                if (SchemaUtils.projectsRowLineage(fileProjection)) {
                    throw new IcebergConnectorException(
                            CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                            "Iceberg row lineage projection is unavailable for ORC data files");
                }
                Schema projectionWithoutConstantAndMetadataFields =
                        TypeUtil.selectNot(
                                fileProjection,
                                Sets.union(partition.keySet(), MetadataColumns.metadataFieldIds()));
                ORC.ReadBuilder orc =
                        ORC.read(input)
                                .caseSensitive(caseSensitive)
                                .project(projectionWithoutConstantAndMetadataFields)
                                .createReaderFunc(
                                        fileSchema ->
                                                GenericOrcReader.buildReader(
                                                        fileProjection, fileSchema, partition))
                                .split(start, length)
                                .filter(residual);
                return orc.build();
            default:
                throw new IcebergConnectorException(
                        CommonErrorCodeDeprecated.UNSUPPORTED_OPERATION,
                        String.format("Cannot read %s file: %s", format.name(), input.location()));
        }
    }

    /**
     * Preserves lineage stored in the writer schema. When that schema has no row ID column, it
     * derives IDs from the file's first row ID and each record's physical position. Positions
     * advance before delete and residual filtering so filters cannot renumber rows.
     */
    private static class AvroLineageReader extends PlannedDataReader<Record> {
        private final boolean projectsRowId;
        private final Long firstRowId;
        private boolean inheritsRowId;
        private Supplier<Long> startPosition;
        private long nextRowPosition;

        AvroLineageReader(Schema projection, Map<Integer, ?> constants) {
            super(projection, constants);
            int rowIdField = MetadataColumns.ROW_ID.fieldId();
            projectsRowId = projection.findField(rowIdField) != null;
            firstRowId = (Long) constants.get(rowIdField);
        }

        @Override
        public void setSchema(org.apache.avro.Schema writerSchema) {
            super.setSchema(writerSchema);
            inheritsRowId =
                    projectsRowId
                            && firstRowId != null
                            && writerSchema.getFields().stream()
                                    .noneMatch(
                                            field ->
                                                    AvroSchemaUtil.hasFieldId(field)
                                                            && AvroSchemaUtil.getFieldId(field)
                                                                    == MetadataColumns.ROW_ID
                                                                            .fieldId());
        }

        /**
         * Saves the position supplier until the first read, when the Avro iterable owns the stream.
         * Resolving it earlier can open a stream during iterator setup.
         */
        @Override
        public void setRowPositionSupplier(Supplier<Long> supplier) {
            startPosition = supplier;
        }

        @Override
        public Record read(Record reuse, Decoder decoder) throws IOException {
            if (startPosition != null) {
                // Resolving a split position can read the file. Wait until Avro owns the stream.
                super.setRowPositionSupplier(startPosition);
                if (inheritsRowId) {
                    nextRowPosition = startPosition.get();
                }
                startPosition = null;
            }
            Record record = super.read(reuse, decoder);
            if (inheritsRowId) {
                // Iceberg 1.10 returns the first row ID unchanged for absent Avro fields.
                record.setField(MetadataColumns.ROW_ID.name(), firstRowId + nextRowPosition++);
            }
            return record;
        }
    }

    /**
     * Converts identity partition values to generic values. Iceberg 1.10 leaves {@code
     * timestamp_ns} / {@code timestamptz_ns} values as nanoseconds.
     */
    private static Object convertConstant(Type type, Object value) {
        if (value != null && type.typeId() == Type.TypeID.TIMESTAMP_NANO) {
            return ((Types.TimestampNanoType) type).shouldAdjustToUTC()
                    ? DateTimeUtil.timestamptzFromNanos((Long) value)
                    : DateTimeUtil.timestampFromNanos((Long) value);
        }
        return IdentityPartitionConverters.convertConstant(type, value);
    }

    @Override
    public void close() {
        fileIO.close();
    }
}
