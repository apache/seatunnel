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

package org.apache.seatunnel.api.sink;

import org.apache.seatunnel.shade.com.typesafe.config.Config;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.utils.ExceptionUtils;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Samples dirty-record diagnostics and applies an optional count threshold to every record.
 *
 * <p>The default counter belongs to this collector instance, and payload values remain hidden
 * unless full logging is explicitly configured.
 */
@Slf4j
public class LogDirtyRecordCollector implements DirtyRecordCollector {

    public static final Option<String> LOG_LEVEL =
            Options.key("log_level")
                    .stringType()
                    .defaultValue("ERROR")
                    .withDescription("Log level used for dirty records.");
    public static final Option<Long> LOG_FIRST_N_RECORDS =
            Options.key("log_first_n_records")
                    .longType()
                    .defaultValue(10L)
                    .withDescription(
                            "Log the first non-negative number of dirty records per collector.");
    public static final Option<Long> LOG_EVERY_N_RECORDS =
            Options.key("log_every_n_records")
                    .longType()
                    .defaultValue(1000L)
                    .withDescription(
                            "Log every Nth dirty record per collector; must be positive, and 1 logs every record.");
    public static final Option<Boolean> INCLUDE_STACK_TRACE =
            Options.key("include_stack_trace")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Include the full exception stack trace when logging dirty records; when mask_fields is configured, only the exception class name is logged.");
    public static final Option<Long> THRESHOLD =
            Options.key("threshold")
                    .longType()
                    .defaultValue(-1L)
                    .withDescription(
                            "Dirty record count at which the threshold action runs; non-positive values disable it.");
    public static final Option<Boolean> FAIL_ON_THRESHOLD =
            Options.key("fail_on_threshold")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Fail the job when the configured threshold is reached.");
    public static final Option<String> LOG_PAYLOAD =
            Options.key("log_payload")
                    .stringType()
                    .defaultValue("false")
                    .withDescription(
                            "Payload detail: false logs arity, fields logs field names, full logs values.");
    public static final Option<List<String>> MASK_FIELDS =
            Options.key("mask_fields")
                    .listType()
                    .defaultValue(Collections.emptyList())
                    .withDescription(
                            "Case-insensitive field names masked when log_payload is full.");

    private static final long serialVersionUID = 1L;
    private static final Set<String> SUPPORTED_KEYS =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(
                                    DirtyCollectorConfigProcessor.DIRTY_TYPE.key(),
                                    LOG_LEVEL.key(),
                                    LOG_FIRST_N_RECORDS.key(),
                                    LOG_EVERY_N_RECORDS.key(),
                                    INCLUDE_STACK_TRACE.key(),
                                    THRESHOLD.key(),
                                    FAIL_ON_THRESHOLD.key(),
                                    LOG_PAYLOAD.key(),
                                    MASK_FIELDS.key())));
    private static final Set<String> SUPPORTED_LOG_LEVELS =
            Collections.unmodifiableSet(
                    new HashSet<>(Arrays.asList("ERROR", "WARN", "INFO", "DEBUG")));
    private static final Set<String> SUPPORTED_LOG_PAYLOADS =
            Collections.unmodifiableSet(new HashSet<>(Arrays.asList("false", "fields", "full")));

    private String logLevel = LOG_LEVEL.defaultValue();
    private long logFirstNRecords = LOG_FIRST_N_RECORDS.defaultValue();
    private long logEveryNRecords = LOG_EVERY_N_RECORDS.defaultValue();
    // Local observations bound diagnostics independently of potentially shared counter reads.
    private final AtomicLong observedRecords = new AtomicLong();
    private final AtomicLong loggedRecords = new AtomicLong();
    // Repeated writer cleanup must not emit duplicate close summaries.
    private final AtomicBoolean summaryLogged = new AtomicBoolean();
    private boolean includeStackTrace = INCLUDE_STACK_TRACE.defaultValue();
    private long threshold = THRESHOLD.defaultValue();
    private boolean failOnThreshold = FAIL_ON_THRESHOLD.defaultValue();
    private final AtomicBoolean thresholdNoticeLogged = new AtomicBoolean();
    private final AtomicBoolean unmatchedMaskWarned = new AtomicBoolean();
    private String logPayload = LOG_PAYLOAD.defaultValue();
    private Set<String> maskFields = new HashSet<>();
    private final AtomicLong dirtyRecordCount = new AtomicLong();

    @Override
    public void init(Config config) {
        if (config == null) {
            return;
        }
        for (String key : config.root().keySet()) {
            if (!SUPPORTED_KEYS.contains(key)) {
                throw new IllegalArgumentException(
                        "Unsupported dirty.collector option '" + key + "' for type 'log'");
            }
            if (config.getIsNull(key)) {
                throw new IllegalArgumentException(
                        "dirty.collector option '" + key + "' must not be null");
            }
        }
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromConfig(config);
        String rawLogLevel = readonlyConfig.get(LOG_LEVEL);
        String normalizedLogLevel = rawLogLevel.trim().toUpperCase(Locale.ROOT);
        if (!SUPPORTED_LOG_LEVELS.contains(normalizedLogLevel)) {
            throw new IllegalArgumentException(
                    "Unsupported "
                            + LOG_LEVEL.key()
                            + " '"
                            + rawLogLevel
                            + "'; expected one of ERROR, WARN, INFO, DEBUG");
        }
        this.logLevel = normalizedLogLevel;

        this.logFirstNRecords = readonlyConfig.get(LOG_FIRST_N_RECORDS);
        if (logFirstNRecords < 0) {
            throw new IllegalArgumentException(LOG_FIRST_N_RECORDS.key() + " must be non-negative");
        }
        this.logEveryNRecords = readonlyConfig.get(LOG_EVERY_N_RECORDS);
        if (logEveryNRecords <= 0) {
            throw new IllegalArgumentException(LOG_EVERY_N_RECORDS.key() + " must be positive");
        }
        this.includeStackTrace = readonlyConfig.get(INCLUDE_STACK_TRACE);
        this.threshold = readonlyConfig.get(THRESHOLD);
        this.failOnThreshold = readonlyConfig.get(FAIL_ON_THRESHOLD);
        if (failOnThreshold && threshold <= 0) {
            throw new IllegalArgumentException(
                    FAIL_ON_THRESHOLD.key()
                            + " requires a positive "
                            + THRESHOLD.key()
                            + "; got "
                            + threshold);
        }

        String rawLogPayload = readonlyConfig.get(LOG_PAYLOAD);
        String normalizedLogPayload = rawLogPayload.trim().toLowerCase(Locale.ROOT);
        if (!SUPPORTED_LOG_PAYLOADS.contains(normalizedLogPayload)) {
            throw new IllegalArgumentException(
                    "Unsupported "
                            + LOG_PAYLOAD.key()
                            + " '"
                            + rawLogPayload
                            + "'; expected one of false, fields, full");
        }
        this.logPayload = normalizedLogPayload;

        List<String> configuredMaskFields = readonlyConfig.get(MASK_FIELDS);
        Set<String> normalizedMasks = new HashSet<>();
        for (String value : configuredMaskFields) {
            if (value == null || value.trim().isEmpty()) {
                throw new IllegalArgumentException(
                        MASK_FIELDS.key() + " entries must be non-blank");
            }
            normalizedMasks.add(value.trim().toLowerCase(Locale.ROOT));
        }
        this.maskFields = normalizedMasks;
        if (!maskFields.isEmpty() && includeStackTrace) {
            log.warn(
                    "mask_fields is configured with include_stack_trace=true; only exception class names will be logged to avoid leaking masked values");
        }
        if ("full".equals(logPayload)) {
            log.warn("Dirty collector payload logging is enabled in full mode");
        }
    }

    @Override
    public void collect(
            int subTaskIndex,
            Object dirtyRecord,
            Throwable exception,
            String errorMessage,
            CatalogTable catalogTable) {
        long currentCount = dirtyRecordCount.incrementAndGet();
        if (shouldLogRecord()) {
            String messageText =
                    !maskFields.isEmpty()
                            ? "<redacted>"
                            : (errorMessage != null ? errorMessage : "");
            String logMessage =
                    String.format(
                            "Dirty record collected (exception) - SubTask: %d, %s, Count: %d, Record: %s, Error: %s",
                            subTaskIndex,
                            formatTableInfo(catalogTable),
                            currentCount,
                            summarizeRecord(dirtyRecord, catalogTable),
                            messageText);
            if (includeStackTrace && exception != null) {
                logMessage +=
                        "\nException: "
                                + (!maskFields.isEmpty()
                                        ? exception.getClass().getName()
                                        : ExceptionUtils.getMessage(exception));
            }
            doLog(logMessage);
            loggedRecords.incrementAndGet();
        }
        evaluateThreshold(currentCount);
    }

    @Override
    public void collectFromUserRule(
            int subTaskIndex,
            Object record,
            Throwable exception,
            String errorMessage,
            CatalogTable catalogTable) {
        long currentCount = dirtyRecordCount.incrementAndGet();
        if (shouldLogRecord()) {
            String reasonText =
                    !maskFields.isEmpty()
                            ? "<redacted>"
                            : (errorMessage != null ? errorMessage : "");
            String logMessage =
                    String.format(
                            "Dirty record collected (user rule) - SubTask: %d, %s, Count: %d, Record: %s, Reason: %s",
                            subTaskIndex,
                            formatTableInfo(catalogTable),
                            currentCount,
                            summarizeRecord(record, catalogTable),
                            reasonText);
            if (includeStackTrace && exception != null) {
                logMessage +=
                        "\nException: "
                                + (!maskFields.isEmpty()
                                        ? exception.getClass().getName()
                                        : ExceptionUtils.getMessage(exception));
            }
            doLog(logMessage);
            loggedRecords.incrementAndGet();
        }
        evaluateThreshold(currentCount);
    }

    /**
     * Emits one local sampling summary after collection ends. Sampling only limits diagnostics;
     * every record still contributes to the dirty threshold.
     */
    @Override
    public void close() {
        long observed = observedRecords.get();
        if (observed > 0 && summaryLogged.compareAndSet(false, true) && isLogEnabled()) {
            long logged = loggedRecords.get();
            doLog(
                    String.format(
                            "Dirty record collection summary - Observed: %d, Logged: %d, Suppressed: %d",
                            observed, logged, observed - logged));
        }
    }

    @Override
    public long getDirtyRecordCount() {
        return dirtyRecordCount.get();
    }

    private void evaluateThreshold(long count) {
        if (threshold <= 0 || count < threshold) {
            return;
        }
        String message =
                String.format("Dirty record threshold exceeded: %d >= %d", count, threshold);
        if (failOnThreshold) {
            log.error(message + " - Task will be failed!");
            throw new DirtyRecordThresholdExceededException(message);
        } else if (thresholdNoticeLogged.compareAndSet(false, true)) {
            log.warn(message + " - Threshold reached but task continues");
        }
    }

    /**
     * Selects diagnostics using an instance-local sequence independent of shared counter reads.
     * Check the configured level before any payload or exception formatting on the hot path.
     */
    private boolean shouldLogRecord() {
        long sequence = observedRecords.incrementAndGet();
        return (sequence <= logFirstNRecords || sequence % logEveryNRecords == 0) && isLogEnabled();
    }

    private boolean isLogEnabled() {
        switch (logLevel) {
            case "WARN":
                return log.isWarnEnabled();
            case "INFO":
                return log.isInfoEnabled();
            case "DEBUG":
                return log.isDebugEnabled();
            case "ERROR":
            default:
                return log.isErrorEnabled();
        }
    }

    private static String formatTableInfo(CatalogTable catalogTable) {
        return catalogTable != null
                ? String.format(
                        "Table: %s.%s.%s",
                        catalogTable.getTableId().getDatabaseName(),
                        catalogTable.getTableId().getSchemaName(),
                        catalogTable.getTableId().getTableName())
                : "Table: unknown";
    }

    private String summarizeRecord(Object dirtyRecord, CatalogTable catalogTable) {
        if (!(dirtyRecord instanceof SeaTunnelRow)) {
            return dirtyRecord == null ? "null" : "payloadType=" + dirtyRecord.getClass().getName();
        }
        SeaTunnelRow row = (SeaTunnelRow) dirtyRecord;
        if ("fields".equals(logPayload)) {
            return summarizeFieldNames(row, catalogTable);
        }
        if ("full".equals(logPayload)) {
            return summarizeFullRow(row, catalogTable);
        }
        return "fields=" + row.getArity();
    }

    private String summarizeFieldNames(SeaTunnelRow row, CatalogTable catalogTable) {
        List<String> authoritativeFieldNames = getAuthoritativeFieldNames(row, catalogTable);
        List<String> fieldNames =
                authoritativeFieldNames != null
                        ? authoritativeFieldNames
                        : buildPositionalFieldNames(row.getArity());
        List<String> nonNullFields = new ArrayList<>();
        for (int i = 0; i < row.getArity(); i++) {
            if (row.getField(i) != null) {
                nonNullFields.add(fieldNames.get(i));
            }
        }
        return "nonNullFields=" + nonNullFields;
    }

    private String summarizeFullRow(SeaTunnelRow row, CatalogTable catalogTable) {
        List<String> authoritativeFieldNames = getAuthoritativeFieldNames(row, catalogTable);
        if (authoritativeFieldNames == null) {
            List<String> positionalFieldNames = buildPositionalFieldNames(row.getArity());
            boolean failClosedMask = !maskFields.isEmpty();
            List<String> values = new ArrayList<>(row.getArity());
            for (int i = 0; i < row.getArity(); i++) {
                values.add(
                        positionalFieldNames.get(i)
                                + "="
                                + (failClosedMask ? "***" : row.getField(i)));
            }
            return values.toString();
        }
        if (!maskFields.isEmpty() && !unmatchedMaskWarned.get()) {
            Set<String> availableNames = new HashSet<>();
            for (String fieldName : authoritativeFieldNames) {
                availableNames.add(fieldName.toLowerCase(Locale.ROOT));
            }
            List<String> unmatched = new ArrayList<>();
            for (String maskField : maskFields) {
                if (!availableNames.contains(maskField)) {
                    unmatched.add(maskField);
                }
            }
            if (!unmatched.isEmpty() && unmatchedMaskWarned.compareAndSet(false, true)) {
                log.warn(
                        "Configured mask_fields {} do not match any column in {} (available columns: {})",
                        unmatched,
                        formatTableInfo(catalogTable),
                        authoritativeFieldNames);
            }
        }
        List<String> values = new ArrayList<>(row.getArity());
        for (int i = 0; i < row.getArity(); i++) {
            String fieldName = authoritativeFieldNames.get(i);
            Object value = row.getField(i);
            values.add(
                    fieldName
                            + "="
                            + (maskFields.contains(fieldName.toLowerCase(Locale.ROOT))
                                    ? "***"
                                    : value));
        }
        return values.toString();
    }

    /**
     * Resolves authoritative column names for {@code row}, or {@code null} when schema metadata is
     * missing, incomplete, or disagrees with row arity so named masks fail closed.
     */
    private List<String> getAuthoritativeFieldNames(SeaTunnelRow row, CatalogTable catalogTable) {
        if (catalogTable == null || catalogTable.getTableSchema() == null) {
            return null;
        }
        List<Column> columns = catalogTable.getTableSchema().getColumns();
        if (columns == null || columns.size() != row.getArity()) {
            return null;
        }
        List<String> fieldNames = new ArrayList<>(columns.size());
        for (Column column : columns) {
            if (column == null || column.getName() == null || column.getName().isEmpty()) {
                return null;
            }
            fieldNames.add(column.getName());
        }
        return fieldNames;
    }

    private List<String> buildPositionalFieldNames(int arity) {
        List<String> fieldNames = new ArrayList<>(arity);
        for (int i = 0; i < arity; i++) {
            fieldNames.add("field_" + i);
        }
        return fieldNames;
    }

    private void doLog(String logMessage) {
        switch (logLevel) {
            case "ERROR":
                log.error(logMessage);
                break;
            case "WARN":
                log.warn(logMessage);
                break;
            case "INFO":
                log.info(logMessage);
                break;
            case "DEBUG":
                log.debug(logMessage);
                break;
            default:
                log.error(logMessage);
        }
    }
}
