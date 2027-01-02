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
import org.apache.seatunnel.api.sink.MultiTableResourceManager;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.schema.handler.AlterTableSchemaEventHandler;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.bigquery.client.BigQueryClientFactory;
import org.apache.seatunnel.connectors.bigquery.convert.BigQuerySerializer;
import org.apache.seatunnel.connectors.bigquery.exception.BigQueryConnectorErrorCode;
import org.apache.seatunnel.connectors.bigquery.exception.BigQueryConnectorException;
import org.apache.seatunnel.connectors.bigquery.option.BigQuerySinkOptions;
import org.apache.seatunnel.connectors.bigquery.schema.BigQuerySchemaChangeManager;
import org.apache.seatunnel.connectors.bigquery.sink.committer.BigQueryCommitInfo;
import org.apache.seatunnel.connectors.bigquery.sink.writer.BigQueryWriter;

import org.json.JSONArray;
import org.json.JSONObject;

import com.google.api.core.ApiFuture;
import com.google.cloud.bigquery.storage.v1.AppendRowsResponse;
import com.google.cloud.bigquery.storage.v1.BigQueryWriteClient;
import com.google.cloud.bigquery.storage.v1.Exceptions;
import com.google.cloud.bigquery.storage.v1.Exceptions.SchemaMismatchedException;
import io.grpc.Status;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.TimeUnit;

/**
 * Base sink writer shared by batch and streaming BigQuery writers. It owns the shared BigQuery
 * Storage Write API client lifecycle for multi-table sink replicas and coordinates BigQuery schema
 * evolution (see {@link #applySchemaChange}) on top of it.
 */
@Slf4j
public abstract class AbstractBigQuerySinkWriter
        implements SinkWriter<SeaTunnelRow, BigQueryCommitInfo, BigQuerySinkState>,
                SupportMultiTableSinkWriter<BigQueryWriteClient>,
                SupportSchemaEvolutionSinkWriter {
    private static final long SCHEMA_PROPAGATION_RETRY_TIMEOUT_MILLIS =
            TimeUnit.MINUTES.toMillis(5);
    private static final long SCHEMA_PROPAGATION_INITIAL_RETRY_DELAY_MILLIS = 1_000L;
    private static final long SCHEMA_PROPAGATION_MAX_RETRY_DELAY_MILLIS = 10_000L;
    // What a row costs in an AppendRows request beyond SeaTunnelRow#getBytesSize, at most: a tag
    // and a ten-byte varint for each field, and the two CDC pseudo columns of a streaming row.
    private static final int FIELD_OVERHEAD_BYTES = 12;
    private static final int CHANGE_COLUMNS_OVERHEAD_BYTES = 80;
    // How the Storage Write API client words its refusal of a request over its size limit.
    private static final String REQUEST_TOO_LARGE_DESCRIPTION = "MessageSize is too large";

    protected final ReadonlyConfig config;
    protected BigQuerySerializer serializer;
    // Mutable: assigned by the constructor, by setMultiTableResourceManager() when the multi-table
    // sink runtime injects the shared client, or by ensureStreamWriter() on first use otherwise.
    protected BigQueryWriteClient client;
    protected BigQueryWriter streamWriter;
    protected TableSchema tableSchema;
    // True only for a client created by ensureStreamWriter(), which close() must release. A client
    // injected by the multi-table runtime is shared with sibling writers and must stay open.
    private boolean ownsClient;

    protected final int batchSize;
    private final long batchMaxBytes;
    protected JSONArray buffer = new JSONArray();
    // Estimated size of the rows in the buffer, see estimateRowBytes().
    protected long bufferedBytes;
    private BigQuerySchemaChangeManager schemaChangeManager;
    private boolean storageSchemaPropagationPending;

    protected AbstractBigQuerySinkWriter(
            ReadonlyConfig readOnlyConfig,
            BigQueryWriter streamWriter,
            BigQuerySerializer serializer) {
        this(readOnlyConfig, streamWriter, serializer, null, null);
    }

    protected AbstractBigQuerySinkWriter(
            ReadonlyConfig readOnlyConfig, BigQuerySerializer serializer, TableSchema tableSchema) {
        this(readOnlyConfig, null, serializer, tableSchema, null);
    }

    protected AbstractBigQuerySinkWriter(
            ReadonlyConfig readOnlyConfig,
            BigQueryWriter streamWriter,
            BigQuerySerializer serializer,
            TableSchema tableSchema,
            BigQueryWriteClient client) {
        this.config = readOnlyConfig;
        this.batchSize = readOnlyConfig.get(BigQuerySinkOptions.BATCH_SIZE);
        this.batchMaxBytes = readOnlyConfig.get(BigQuerySinkOptions.BATCH_MAX_BYTES);
        this.streamWriter = streamWriter;
        this.serializer = serializer;
        this.tableSchema = tableSchema;
        this.client = client;
    }

    @Override
    public MultiTableResourceManager<BigQueryWriteClient> initMultiTableResourceManager(
            int tableSize, int queueSize) {
        return new BigQueryMultiTableResourceManager(BigQueryClientFactory.getWriteClient(config));
    }

    @Override
    public void setMultiTableResourceManager(
            MultiTableResourceManager<BigQueryWriteClient> manager, int queueIndex) {
        log.info("Injecting shared client and initializing BigQuery stream writer...");
        this.client = manager.getSharedResource().get();
        ensureStreamWriter();
    }

    /**
     * Prepares the stream writer if it does not exist yet. A sink with several inputs is not
     * wrapped in the multi-table sink, so {@link #setMultiTableResourceManager} is never called and
     * the writer has to open its own client on first use.
     */
    protected void ensureStreamWriter() {
        if (streamWriter != null) {
            return;
        }
        if (client == null) {
            client = BigQueryClientFactory.getWriteClient(config);
            ownsClient = true;
        }
        streamWriter = openStreamWriter();
    }

    /** Opens the stream this writer appends to, using {@link #client}. */
    protected abstract BigQueryWriter openStreamWriter();

    /**
     * Adds a row to the buffer and sends the buffer once it holds {@code batch_size} rows or {@code
     * batch_max_bytes} estimated bytes. A row that would take the buffer over the byte limit is
     * added after the rows before it are sent, so only a single row larger than the limit is sent
     * above it.
     *
     * @param element row to buffer
     * @param includeChangeType whether the BigQuery CDC pseudo columns are written with the row
     */
    protected void bufferRow(SeaTunnelRow element, boolean includeChangeType) {
        JSONObject row = serializer.convert(element, includeChangeType);
        long rowBytes = estimateRowBytes(element, includeChangeType);
        if (buffer.length() > 0 && bufferedBytes + rowBytes > batchMaxBytes) {
            flush();
        }
        buffer.put(row);
        bufferedBytes += rowBytes;
        if (buffer.length() >= batchSize || bufferedBytes >= batchMaxBytes) {
            flush();
        }
    }

    /**
     * Estimates what a row adds to an AppendRows request. The real size is known only after the
     * client has encoded the request. The estimate counts a string by its characters, so text
     * outside ASCII can take up to three times as many bytes as estimated.
     */
    private static long estimateRowBytes(SeaTunnelRow element, boolean includeChangeType) {
        long bytes = element.getBytesSize() + (long) element.getArity() * FIELD_OVERHEAD_BYTES;
        return includeChangeType ? bytes + CHANGE_COLUMNS_OVERHEAD_BYTES : bytes;
    }

    protected void flush() {
        if (buffer.length() == 0) return;
        ensureStreamWriter();

        JSONArray dataToSend = buffer;
        long bytesToSend = bufferedBytes;
        buffer = new JSONArray();
        bufferedBytes = 0;

        try {
            appendRows(dataToSend);
            streamWriter.onAppendSuccess(dataToSend.length());
            log.info("Successfully appended {} rows.", dataToSend.length());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            buffer = dataToSend;
            bufferedBytes = bytesToSend;
            throw new BigQueryConnectorException(BigQueryConnectorErrorCode.APPEND_ROWS_FAILED, e);
        } catch (Exception e) {
            buffer = dataToSend;
            bufferedBytes = bytesToSend;
            throw appendFailure(e, dataToSend.length());
        }
    }

    /**
     * Wraps the failure of an append. When the client refused the request for its size, the message
     * names the options that bound a batch, because sending the same rows again cannot succeed.
     *
     * @param cause failure of the append
     * @param rowCount number of rows in the request
     * @return the exception to throw
     */
    protected BigQueryConnectorException appendFailure(Exception cause, int rowCount) {
        if (!isRequestTooLarge(cause)) {
            return new BigQueryConnectorException(
                    BigQueryConnectorErrorCode.APPEND_ROWS_FAILED, cause);
        }
        String message =
                rowCount == 1
                        ? String.format(
                                "A single row is larger than the BigQuery AppendRows request "
                                        + "size limit and cannot be written to %s.",
                                streamWriter.getStreamName())
                        : String.format(
                                "A batch of %d rows for %s is larger than the BigQuery "
                                        + "AppendRows request size limit. Lower %s (now %d) or "
                                        + "%s (now %d).",
                                rowCount,
                                streamWriter.getStreamName(),
                                BigQuerySinkOptions.BATCH_MAX_BYTES.key(),
                                batchMaxBytes,
                                BigQuerySinkOptions.BATCH_SIZE.key(),
                                batchSize);
        return new BigQueryConnectorException(
                BigQueryConnectorErrorCode.APPEND_ROWS_FAILED, message, cause);
    }

    private static boolean isRequestTooLarge(Throwable throwable) {
        Status status = Status.fromThrowable(throwable);
        return status.getCode() == Status.Code.INVALID_ARGUMENT
                && status.getDescription() != null
                && status.getDescription().contains(REQUEST_TOO_LARGE_DESCRIPTION);
    }

    /**
     * Retries the first append after a schema change while the Storage Write API catches up with
     * the table metadata. BigQuery can expose the new column through the REST API before the
     * Storage Write API accepts rows using it.
     */
    protected AppendRowsResponse appendRows(JSONArray dataToSend) throws Exception {
        if (!storageSchemaPropagationPending) {
            ApiFuture<AppendRowsResponse> future = streamWriter.append(dataToSend);
            return future.get(60, TimeUnit.SECONDS);
        }

        long retryDeadline = 0L;
        int retryCount = 0;

        while (true) {
            try {
                ApiFuture<AppendRowsResponse> future = streamWriter.append(dataToSend);
                AppendRowsResponse response = future.get(60, TimeUnit.SECONDS);
                if (storageSchemaPropagationPending && isSchemaMismatch(response)) {
                    if (retryDeadline == 0L) {
                        retryDeadline =
                                System.currentTimeMillis()
                                        + SCHEMA_PROPAGATION_RETRY_TIMEOUT_MILLIS;
                    }
                    if (!retrySchemaPropagation(retryDeadline, retryCount++, dataToSend.length())) {
                        throw new BigQueryConnectorException(
                                BigQueryConnectorErrorCode.APPEND_ROWS_FAILED,
                                "BigQuery Storage Write API did not detect the updated table "
                                        + "schema within 5 minutes: "
                                        + response.getError().getMessage());
                    }
                    continue;
                }
                if (!response.hasError()) {
                    storageSchemaPropagationPending = false;
                }
                return response;
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                if (!storageSchemaPropagationPending || !isSchemaMismatch(e)) {
                    throw e;
                }
                if (retryDeadline == 0L) {
                    retryDeadline =
                            System.currentTimeMillis() + SCHEMA_PROPAGATION_RETRY_TIMEOUT_MILLIS;
                }
                if (!retrySchemaPropagation(retryDeadline, retryCount++, dataToSend.length())) {
                    throw e;
                }
            }
        }
    }

    private boolean retrySchemaPropagation(long retryDeadline, int retryCount, int rowCount)
            throws InterruptedException {
        long remainingMillis = retryDeadline - System.currentTimeMillis();
        if (remainingMillis <= 0) {
            return false;
        }

        long retryDelayMillis =
                Math.min(
                        SCHEMA_PROPAGATION_INITIAL_RETRY_DELAY_MILLIS << Math.min(retryCount, 4),
                        SCHEMA_PROPAGATION_MAX_RETRY_DELAY_MILLIS);
        retryDelayMillis = Math.min(retryDelayMillis, remainingMillis);
        log.warn(
                "BigQuery Storage Write API has not detected the updated table schema yet. "
                        + "Retrying the same {} rows in {} ms.",
                rowCount,
                retryDelayMillis);
        waitForSchemaPropagation(retryDelayMillis);
        if (streamWriter.isClosed()) {
            log.warn(
                    "The BigQuery writer closed while waiting for schema propagation. "
                            + "Recreating it before retrying.");
            streamWriter = streamWriter.refreshSchema(client, config);
        }
        return true;
    }

    void waitForSchemaPropagation(long delayMillis) throws InterruptedException {
        Thread.sleep(delayMillis);
    }

    private boolean isSchemaMismatch(AppendRowsResponse response) {
        return response != null
                && response.hasError()
                && isSchemaMismatch(Exceptions.toStorageException(response.getError(), null));
    }

    private boolean isSchemaMismatch(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof SchemaMismatchedException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    protected boolean flushOnClose() {
        return true;
    }

    /**
     * Flushes rows encoded with the old schema, applies the BigQuery DDL, and rebuilds both the row
     * serializer and JSON stream writer before rows with the new schema are accepted.
     */
    @Override
    public void applySchemaChange(SchemaChangeEvent event) {
        if (!config.get(BigQuerySinkOptions.SCHEMA_EVOLUTION_ENABLED)) {
            throw new BigQueryConnectorException(
                    BigQueryConnectorErrorCode.SCHEMA_CHANGE_FAILED,
                    "Received schema change event but schema_evolution_enabled=false. "
                            + "Enable it on the BigQuery sink or disable schema-changes.enabled "
                            + "on the CDC source.");
        }

        if (tableSchema == null) {
            throw new BigQueryConnectorException(
                    BigQueryConnectorErrorCode.SCHEMA_CHANGE_FAILED,
                    "The current SeaTunnel table schema is required to apply a BigQuery schema "
                            + "change.");
        }
        TableSchema evolvedTableSchema =
                new AlterTableSchemaEventHandler().reset(tableSchema).apply(event);
        BigQuerySerializer evolvedSerializer =
                new BigQuerySerializer(evolvedTableSchema.toPhysicalRowDataType(), config);

        ensureStreamWriter();
        flush();
        getSchemaChangeManager().applySchemaChange(event);
        BigQueryWriter evolvedWriter = streamWriter.refreshSchema(client, config);

        this.tableSchema = evolvedTableSchema;
        this.serializer = evolvedSerializer;
        this.streamWriter = evolvedWriter;
        this.storageSchemaPropagationPending = true;
    }

    private BigQuerySchemaChangeManager getSchemaChangeManager() {
        if (schemaChangeManager == null) {
            schemaChangeManager = new BigQuerySchemaChangeManager(config);
        }
        return schemaChangeManager;
    }

    @Override
    public void close() {
        try {
            if (flushOnClose()) {
                flush();
            }
        } finally {
            try {
                if (streamWriter != null) {
                    streamWriter.close();
                }
            } catch (Exception e) {
                log.warn("Failed to close streamWriter", e);
            }
            // The shared BigQueryWriteClient is owned by BigQueryMultiTableResourceManager and is
            // closed once for the whole multi-table sink writer group; closing it per-writer here
            // would break sibling replica writers still using it.
            if (ownsClient) {
                try {
                    client.close();
                } catch (Exception e) {
                    log.warn("Failed to close BigQueryWriteClient", e);
                }
            }
        }
    }
}
