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

package org.apache.seatunnel.connectors.seatunnel.hudi.sink.writer;

import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.Pair;

import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.hudi.config.HudiTableConfig;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiConnectorException;
import org.apache.seatunnel.connectors.seatunnel.hudi.exception.HudiErrorCode;
import org.apache.seatunnel.connectors.seatunnel.hudi.sink.client.WriteClientProvider;
import org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert.HudiRecordConverter;
import org.apache.seatunnel.connectors.seatunnel.hudi.sink.state.HudiCommitInfo;

import org.apache.avro.Schema;
import org.apache.hudi.avro.AvroSchemaUtils;
import org.apache.hudi.client.HoodieJavaWriteClient;
import org.apache.hudi.client.WriteStatus;
import org.apache.hudi.common.model.HoodieAvroPayload;
import org.apache.hudi.common.model.HoodieKey;
import org.apache.hudi.common.model.HoodieRecord;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.hudi.sink.convert.AvroSchemaConverter.convertToSchema;

@Slf4j
public class HudiRecordWriter implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(HudiRecordWriter.class);

    private final HudiTableConfig hudiTableConfig;

    private final WriteClientProvider clientProvider;

    private final HudiRecordConverter recordConverter;

    private final SeaTunnelRowType seaTunnelRowType;

    private Schema schema;

    private transient int batchCount = 0;

    private final List<HoodieRecord<HoodieAvroPayload>> writeRecords;

    private final List<HoodieKey> deleteRecordKeys;

    private final LinkedHashMap<HoodieKey, Pair<Boolean, HoodieRecord<HoodieAvroPayload>>> buffer =
            new LinkedHashMap<>();

    private transient volatile boolean closed = false;

    private transient volatile Exception flushException;

    private final boolean exactlyOnce;

    /**
     * The instant that collects all the records written since the last prepare commit. It is only
     * used with the exactly-once semantics, and it is committed by the aggregated committer after
     * the checkpoint completes.
     */
    private transient String pendingInstantTime;

    /** The write statuses of {@link #pendingInstantTime}, they are required to commit it. */
    private final List<WriteStatus> pendingWriteStatuses;

    public HudiRecordWriter(
            HudiTableConfig hudiTableConfig,
            WriteClientProvider clientProvider,
            SeaTunnelRowType seaTunnelRowType) {
        this(hudiTableConfig, clientProvider, seaTunnelRowType, false);
    }

    public HudiRecordWriter(
            HudiTableConfig hudiTableConfig,
            WriteClientProvider clientProvider,
            SeaTunnelRowType seaTunnelRowType,
            boolean exactlyOnce) {
        this.hudiTableConfig = hudiTableConfig;
        this.clientProvider = clientProvider;
        this.seaTunnelRowType = seaTunnelRowType;
        this.writeRecords = new ArrayList<>();
        this.deleteRecordKeys = new ArrayList<>();
        this.pendingWriteStatuses = new ArrayList<>();
        this.recordConverter = new HudiRecordConverter();
        this.exactlyOnce = exactlyOnce;
    }

    public void open() {
        this.schema =
                new Schema.Parser()
                        .parse(
                                convertToSchema(
                                                seaTunnelRowType,
                                                AvroSchemaUtils.getAvroRecordQualifiedName(
                                                        hudiTableConfig.getTableName()))
                                        .toString());
        try {
            clientProvider.getOrCreateClient();
        } catch (Exception e) {
            throw new HudiConnectorException(
                    CommonErrorCodeDeprecated.WRITER_OPERATION_FAILED,
                    "Commit history data error.",
                    e);
        }
    }

    public void writeRecord(SeaTunnelRow record) {
        checkFlushException();
        try {
            prepareRecords(record);
            batchCount++;
            if (hudiTableConfig.getBatchSize() > 0
                    && batchCount >= hudiTableConfig.getBatchSize()) {
                flush();
            }
        } catch (Exception e) {
            throw new HudiConnectorException(
                    CommonErrorCodeDeprecated.WRITER_OPERATION_FAILED,
                    "Writing records to Hudi failed.",
                    e);
        }
    }

    public synchronized void flush() {
        checkFlushException();
        try {
            flushBufferedRecords();
        } catch (RuntimeException e) {
            // A failed/interrupted write may already have committed. Teardown must not replay it.
            flushException = e;
            throw e;
        }
    }

    private void flushBufferedRecords() {
        if (batchCount == 0) {
            log.debug("No data needs to be refreshed, waiting for incoming data.");
            return;
        }
        Boolean preChangeFlag = null;
        Set<Map.Entry<HoodieKey, Pair<Boolean, HoodieRecord<HoodieAvroPayload>>>> entries =
                buffer.entrySet();
        for (Map.Entry<HoodieKey, Pair<Boolean, HoodieRecord<HoodieAvroPayload>>> entry : entries) {
            boolean currentChangeFlag = entry.getValue().getKey();
            if (currentChangeFlag) {
                if (preChangeFlag != null && !preChangeFlag) {
                    executeDelete();
                }
                writeRecords.add(entry.getValue().getValue());
            } else {
                if (preChangeFlag != null && preChangeFlag) {
                    executeWrite();
                }
                deleteRecordKeys.add(entry.getKey());
            }
            preChangeFlag = currentChangeFlag;
        }

        if (preChangeFlag != null) {
            if (preChangeFlag) {
                executeWrite();
            } else {
                executeDelete();
            }
        }
        batchCount = 0;
        buffer.clear();
    }

    private void executeWrite() {
        clientProvider.execute(
                () -> {
                    executeWriteUnderIdentity();
                    return null;
                });
    }

    private void executeWriteUnderIdentity() {
        HoodieJavaWriteClient<HoodieAvroPayload> writeClient = clientProvider.getOrCreateClient();
        String writeInstantTime = instantTimeToWrite(writeClient);
        // write records
        List<WriteStatus> writeStatuses;
        switch (hudiTableConfig.getOpType()) {
            case INSERT:
                writeStatuses = writeClient.insert(writeRecords, writeInstantTime);
                break;
            case UPSERT:
                writeStatuses = writeClient.upsert(writeRecords, writeInstantTime);
                break;
            case BULK_INSERT:
                writeStatuses = writeClient.bulkInsert(writeRecords, writeInstantTime);
                break;
            default:
                throw new HudiConnectorException(
                        HudiErrorCode.UNSUPPORTED_OPERATION,
                        "Unsupported operation type: " + hudiTableConfig.getOpType());
        }
        collectWriteStatuses(writeStatuses);
        writeRecords.clear();
    }

    private void executeDelete() {
        clientProvider.execute(
                () -> {
                    HoodieJavaWriteClient<HoodieAvroPayload> writeClient =
                            clientProvider.getOrCreateClient();
                    List<WriteStatus> writeStatuses =
                            writeClient.delete(deleteRecordKeys, instantTimeToWrite(writeClient));
                    collectWriteStatuses(writeStatuses);
                    return null;
                });
        deleteRecordKeys.clear();
    }

    /**
     * Returns the instant that the current batch is written into.
     *
     * <p>With the at-least-once semantics every batch is written and committed in its own instant
     * by the Hudi client auto-commit. With the exactly-once semantics the client must not commit by
     * itself, all the batches written between two checkpoints share one instant and that instant is
     * committed by the aggregated committer only after the checkpoint completes.
     *
     * @param writeClient the write client of this table
     * @return the instant time to write with
     */
    private String instantTimeToWrite(HoodieJavaWriteClient<HoodieAvroPayload> writeClient) {
        if (!exactlyOnce) {
            return writeClient.startCommit();
        }
        if (pendingInstantTime == null) {
            pendingInstantTime = writeClient.startCommit();
        }
        return pendingInstantTime;
    }

    private void collectWriteStatuses(List<WriteStatus> writeStatuses) {
        if (exactlyOnce && writeStatuses != null) {
            pendingWriteStatuses.addAll(writeStatuses);
        }
    }

    /**
     * Fails the checkpoint when Hudi rejected any record of the pending instant.
     *
     * <p>The exactly-once semantics promises that a committed checkpoint contains all of its
     * records, so a rejected record must fail the job instead of being dropped from a checkpoint
     * that the source will never replay.
     */
    private void checkWriteStatuses() {
        for (WriteStatus writeStatus : pendingWriteStatuses) {
            if (writeStatus.hasErrors() || writeStatus.hasGlobalError()) {
                throw new HudiConnectorException(
                        HudiErrorCode.WRITE_RECORDS_FAILED,
                        String.format(
                                "Hudi rejected %d record(s) of the instant [%s] of table [%s], first failure: %s. "
                                        + "The checkpoint is not committed, so the records can be replayed.",
                                writeStatus.getTotalErrorRecords(),
                                pendingInstantTime,
                                hudiTableConfig.getTableName(),
                                firstFailure(writeStatus)));
            }
        }
    }

    private String firstFailure(WriteStatus writeStatus) {
        if (writeStatus.hasGlobalError()) {
            return String.valueOf(writeStatus.getGlobalError());
        }
        return writeStatus.getErrors().entrySet().stream()
                .findFirst()
                .map(error -> error.getKey() + " -> " + error.getValue())
                .orElse("unknown");
    }

    /**
     * Flushes the buffered records and returns the commit info of the instant that holds the
     * records written since the last prepare commit.
     *
     * <p>The returned commit info is handed over to the aggregated committer, which commits the
     * instant after the checkpoint completes. The writer must not commit the instant by itself,
     * otherwise a failure that replays the records of a checkpoint that never completed would write
     * them twice.
     *
     * @param checkpointId the checkpoint that the instant belongs to
     * @return the commit info, empty when there is no record to commit
     */
    public Optional<HudiCommitInfo> prepareCommit(long checkpointId) {
        flush();
        if (!exactlyOnce || pendingInstantTime == null) {
            return Optional.empty();
        }
        // the checkpoint is only completed when all of its records were accepted, otherwise the
        // rejected records would be dropped from a checkpoint that is never replayed
        checkWriteStatuses();
        HudiCommitInfo commitInfo =
                new HudiCommitInfo(
                        checkpointId, pendingInstantTime, new ArrayList<>(pendingWriteStatuses));
        log.info(
                "Prepare to commit hudi instant [{}] of table [{}] for checkpoint [{}].",
                pendingInstantTime,
                hudiTableConfig.getTableName(),
                checkpointId);
        pendingInstantTime = null;
        pendingWriteStatuses.clear();
        return Optional.of(commitInfo);
    }

    private void rollbackPendingInstant() {
        try {
            clientProvider.getOrCreateClient().rollback(pendingInstantTime);
            LOG.info(
                    "Roll back the hudi instant [{}] of table [{}], no checkpoint committed it.",
                    pendingInstantTime,
                    hudiTableConfig.getTableName());
        } catch (Exception e) {
            LOG.error(
                    "Roll back the hudi instant [{}] of table [{}] failed, please roll it back manually.",
                    pendingInstantTime,
                    hudiTableConfig.getTableName(),
                    e);
        }
    }

    protected void prepareRecords(SeaTunnelRow element) {
        HoodieRecord<HoodieAvroPayload> hoodieAvroPayloadHoodieRecord =
                recordConverter.convertRow(schema, seaTunnelRowType, element, hudiTableConfig);
        HoodieKey recordKey = hoodieAvroPayloadHoodieRecord.getKey();
        boolean changeFlag = changeFlag(element.getRowKind());
        buffer.put(recordKey, Pair.of(changeFlag, hoodieAvroPayloadHoodieRecord));
    }

    private boolean changeFlag(RowKind rowKind) {
        switch (rowKind) {
            case DELETE:
            case UPDATE_BEFORE:
                return false;
            case INSERT:
            case UPDATE_AFTER:
                return true;
            default:
                throw new UnsupportedOperationException("Unknown row kind: " + rowKind);
        }
    }

    protected void checkFlushException() {
        if (flushException != null) {
            throw new HudiConnectorException(
                    HudiErrorCode.FLUSH_DATA_FAILED,
                    "Flush records to Hudi failed.",
                    flushException);
        }
    }

    /** Executes prepared statement and closes all resources of this instance. */
    public synchronized void close() {
        if (!closed) {
            closed = true;
            if (exactlyOnce) {
                // Records written after the last completed checkpoint can not be committed anymore,
                // writing them into a new instant here would leave an instant that is never
                // committed behind.
                if (pendingInstantTime != null) {
                    // the records of this instant are lost: an instant is only committed after the
                    // checkpoint that contains it completes, so a job that ends here either has the
                    // checkpoint disabled or never completed one. Surface it instead of a routine
                    // warning, because the job silently produced no committed output, and roll the
                    // instant back so its files do not stay behind forever: Hudi does not clean up
                    // failed writes itself under the NEVER policy that exactly-once uses.
                    LOG.error(
                            "The records written into hudi instant [{}] of table [{}] are not committed, "
                                    + "because no checkpoint completed after they were written. Please check that the "
                                    + "checkpoint is enabled and that the last checkpoint completed successfully.",
                            pendingInstantTime,
                            hudiTableConfig.getTableName());
                    rollbackPendingInstant();
                }
            } else {
                try {
                    flush();
                } catch (Exception e) {
                    LOG.warn("Flush records to Hudi failed.", e);
                    flushException =
                            new HudiConnectorException(
                                    CommonErrorCodeDeprecated.FLUSH_DATA_FAILED,
                                    "Flush records to Hudi failed.",
                                    e);
                }
            }

            try {
                if (clientProvider != null) {
                    clientProvider.close();
                }
            } catch (Exception e) {
                LOG.warn("Close Hudi record writer failed.", e);
            }
        }
        checkFlushException();
    }
}
