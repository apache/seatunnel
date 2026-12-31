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

package org.apache.seatunnel.connectors.bigquery.sink;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.bigquery.convert.BigQuerySerializer;
import org.apache.seatunnel.connectors.bigquery.exception.BigQueryConnectorErrorCode;
import org.apache.seatunnel.connectors.bigquery.exception.BigQueryConnectorException;
import org.apache.seatunnel.connectors.bigquery.sink.committer.BigQueryCommitInfo;
import org.apache.seatunnel.connectors.bigquery.sink.writer.BigQueryBatchWriter;
import org.apache.seatunnel.connectors.bigquery.sink.writer.BigQueryWriter;

import org.json.JSONArray;

import com.google.api.core.ApiFuture;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.rpc.Code;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

@Slf4j
public class BigQuerySinkBatchWriter extends AbstractBigQuerySinkWriter {
    public static final String BATCH = "batch";

    private final String restoredStreamName;
    private final long restoredNextOffset;
    // Appends that were sent and whose response has not been checked yet, oldest first. Like the
    // row buffer it is not thread-safe: the engine never calls a writer from two threads at once,
    // and responses are read inside those calls, never in a callback.
    private final Deque<PendingAppend> pendingAppends = new ArrayDeque<>();

    public BigQuerySinkBatchWriter(
            ReadonlyConfig readOnlyConfig, BigQuerySerializer serializer, TableSchema tableSchema) {
        this(readOnlyConfig, serializer, tableSchema, null, 0L);
    }

    public BigQuerySinkBatchWriter(
            ReadonlyConfig readOnlyConfig,
            BigQuerySerializer serializer,
            TableSchema tableSchema,
            String restoredStreamName,
            long restoredNextOffset) {
        super(readOnlyConfig, serializer, tableSchema);
        this.restoredStreamName = restoredStreamName;
        this.restoredNextOffset = restoredNextOffset;
    }

    public BigQuerySinkBatchWriter(
            ReadonlyConfig readOnlyConfig,
            BigQueryWriter streamWriter,
            BigQuerySerializer serializer) {
        super(readOnlyConfig, streamWriter, serializer);
        this.restoredStreamName = null;
        this.restoredNextOffset = 0L;
    }

    @Override
    protected BigQueryWriter openStreamWriter() {
        if (restoredStreamName != null && !restoredStreamName.isEmpty()) {
            // The restored stream may still hold rows appended after the checkpoint. They can
            // be neither skipped nor removed, so the replay is written to a new stream.
            BigQueryBatchWriter.retireRestoredStream(
                    client, restoredStreamName, restoredNextOffset);
        }
        return BigQueryBatchWriter.of(client, config);
    }

    /**
     * Sends the buffered rows as one append and returns without waiting for its response, so that
     * the next append can be sent while BigQuery still handles this one. The stream offset of each
     * append fixes the row order. A response is checked before a later append is sent and by {@link
     * #flushAndAwait()}, which every checkpoint calls.
     *
     * <p>The requests in flight are bounded by the flow control of the stream writer, which blocks
     * the append when its limit is reached.
     */
    @Override
    protected void flush() {
        if (buffer.length() == 0) {
            return;
        }
        ensureStreamWriter();

        // The first append after a schema change may have to be repeated until the Storage Write
        // API accepts the new schema, so it is sent alone and awaited.
        boolean awaitResponse = isStorageSchemaPropagationPending();
        if (awaitResponse) {
            awaitPendingAppends();
        } else {
            checkCompletedAppends();
        }

        JSONArray dataToSend = buffer;
        buffer = new JSONArray();

        if (awaitResponse) {
            appendAndAwait(dataToSend);
        } else {
            appendWithoutWaiting(dataToSend);
        }
    }

    @Override
    protected void flushAndAwait() {
        flush();
        awaitPendingAppends();
    }

    private void appendWithoutWaiting(JSONArray dataToSend) {
        long offset = streamWriter.getNextOffset();
        ApiFuture<AppendRowsResponse> future;
        try {
            future = streamWriter.append(dataToSend);
        } catch (Exception e) {
            // Nothing was sent, so the rows stay buffered and the offset does not move.
            buffer = dataToSend;
            throw new BigQueryConnectorException(BigQueryConnectorErrorCode.APPEND_ROWS_FAILED, e);
        }
        // Later appends are sent before this response arrives, so the offset moves now.
        streamWriter.onAppendSent(dataToSend.length());
        pendingAppends.add(new PendingAppend(future, offset, dataToSend.length()));
        log.debug("Sent {} rows at offset {} without waiting.", dataToSend.length(), offset);
    }

    private void appendAndAwait(JSONArray dataToSend) {
        try {
            AppendRowsResponse response = appendRows(dataToSend);

            if (response.hasError()) {
                if (isAlreadyExists(response)) {
                    markAppendAsSuccessful(dataToSend);
                    return;
                }
                throw new BigQueryConnectorException(
                        BigQueryConnectorErrorCode.APPEND_ROWS_FAILED,
                        response.getError().getMessage());
            }

            streamWriter.onAppendSuccess(dataToSend.length());
            log.info("Successfully appended {} rows.", dataToSend.length());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            buffer = dataToSend;
            throw new BigQueryConnectorException(BigQueryConnectorErrorCode.APPEND_ROWS_FAILED, e);
        } catch (Exception e) {
            if (isAlreadyExists(e)) {
                markAppendAsSuccessful(dataToSend);
                return;
            }
            buffer = dataToSend;
            throw new BigQueryConnectorException(BigQueryConnectorErrorCode.APPEND_ROWS_FAILED, e);
        }
    }

    /** Checks the responses that have already arrived, oldest first, without blocking. */
    private void checkCompletedAppends() {
        PendingAppend pending;
        while ((pending = pendingAppends.peek()) != null && pending.future.isDone()) {
            checkAppend(pending);
            pendingAppends.poll();
        }
    }

    /** Waits for the response of every append sent so far, oldest first. */
    private void awaitPendingAppends() {
        PendingAppend pending;
        while ((pending = pendingAppends.peek()) != null) {
            checkAppend(pending);
            pendingAppends.poll();
        }
    }

    /**
     * Waits for the response of one append and fails if BigQuery did not store its rows. The offset
     * sent with the append is what places the rows, so the response carries nothing else to check.
     * A failed append stays at the head of {@link #pendingAppends}, so every later check fails as
     * well and no checkpoint reports an offset past it.
     */
    private void checkAppend(PendingAppend pending) {
        AppendRowsResponse response;
        try {
            response = pending.future.get(APPEND_RESPONSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw appendFailed(pending, e);
        } catch (Exception e) {
            if (isAlreadyExists(e)) {
                logAlreadyAccepted(pending);
                return;
            }
            throw appendFailed(pending, e);
        }

        if (response.hasError()) {
            if (isAlreadyExists(response)) {
                logAlreadyAccepted(pending);
                return;
            }
            throw new BigQueryConnectorException(
                    BigQueryConnectorErrorCode.APPEND_ROWS_FAILED,
                    describe(pending) + " failed: " + response.getError().getMessage());
        }

        log.info("Successfully appended {} rows.", pending.rowCount);
    }

    private BigQueryConnectorException appendFailed(PendingAppend pending, Exception cause) {
        return new BigQueryConnectorException(
                BigQueryConnectorErrorCode.APPEND_ROWS_FAILED,
                describe(pending) + " failed",
                cause);
    }

    private void logAlreadyAccepted(PendingAppend pending) {
        log.info("BigQuery already accepted the {}.", describe(pending));
    }

    private String describe(PendingAppend pending) {
        return String.format(
                "append of %d rows to stream %s at offset %d",
                pending.rowCount, streamWriter.getStreamName(), pending.offset);
    }

    private void markAppendAsSuccessful(JSONArray dataToSend) {
        streamWriter.onAppendSuccess(dataToSend.length());
        log.info(
                "BigQuery already accepted the append at the requested offset; "
                        + "advancing the local offset by {} rows.",
                dataToSend.length());
    }

    private boolean isAlreadyExists(AppendRowsResponse response) {
        if (response == null || !response.hasError()) {
            return false;
        }

        return response.getError().getCode() == Code.ALREADY_EXISTS_VALUE;
    }

    private boolean isAlreadyExists(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof ApiException) {
                StatusCode.Code code = ((ApiException) current).getStatusCode().getCode();
                return code == StatusCode.Code.ALREADY_EXISTS;
            }
            current = current.getCause();
        }
        return false;
    }

    @Override
    public void write(SeaTunnelRow element) {
        buffer.put(serializer.convert(element, false));

        if (buffer.length() >= batchSize) {
            flush();
        }
    }

    @Override
    public Optional<BigQueryCommitInfo> prepareCommit() {
        ensureStreamWriter();
        // The offset reported below must cover only rows BigQuery acknowledged.
        flushAndAwait();

        BigQueryBatchWriter batchWriter = (BigQueryBatchWriter) streamWriter;
        long flushOffset = batchWriter.getNextOffset() - 1;

        if (flushOffset < 0) {
            return Optional.empty();
        }

        return Optional.of(new BigQueryCommitInfo(batchWriter.getStreamName(), flushOffset));
    }

    @Override
    public void abortPrepare() {
        // No external side effect is committed in prepareCommit().
        // Visibility is advanced only by the committer via FlushRows after checkpoint completion.
    }

    @Override
    public List<BigQuerySinkState> snapshotState(long checkpointId) {
        ensureStreamWriter();
        flushAndAwait();

        BigQueryBatchWriter batchWriter = (BigQueryBatchWriter) streamWriter;
        return Collections.singletonList(
                new BigQuerySinkState(
                        batchWriter.getStreamName(), batchWriter.getNextOffset(), checkpointId));
    }

    @Override
    protected boolean flushOnClose() {
        // Batch mode uses BigQuery buffered streams and stores streamName + nextOffset
        // in checkpoint state. Flushing during close could append rows outside the
        // latest checkpoint state and make the external stream offset move ahead of
        // the restored nextOffset, breaking 2PC state recovery contract.
        return false;
    }

    /** An append that was sent and whose response has not been checked yet. */
    private static final class PendingAppend {
        private final ApiFuture<AppendRowsResponse> future;
        private final long offset;
        private final int rowCount;

        private PendingAppend(ApiFuture<AppendRowsResponse> future, long offset, int rowCount) {
            this.future = future;
            this.offset = offset;
            this.rowCount = rowCount;
        }
    }
}
