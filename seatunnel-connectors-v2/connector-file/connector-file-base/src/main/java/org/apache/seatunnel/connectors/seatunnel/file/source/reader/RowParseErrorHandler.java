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

package org.apache.seatunnel.connectors.seatunnel.file.source.reader;

import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.common.exception.SeaTunnelErrorCode;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.file.config.ParseErrorHandleWay;

import lombok.extern.slf4j.Slf4j;

/**
 * Decides whether a failure while converting one already-delimited record into a row is skipped,
 * and keeps the bounded, redacted diagnostics for it.
 *
 * <p>One instance is used for one {@code readProcess} call, so the counters start at zero for every
 * split. Nothing is persisted: re-reading the same split gives the same decisions and the same
 * summary.
 *
 * <p>Logs never contain row content or exception messages, because both can carry the data.
 */
@Slf4j
final class RowParseErrorHandler {

    /** Maximum number of per-row detail lines logged for one split. */
    static final int MAX_DETAIL_LOGS = 10;

    private final boolean skipEnabled;
    private final String file;
    private final long splitStart;
    private long recordCount;
    private long skippedCount;

    /**
     * @param way the configured handling way
     * @param file the credential-free file name used in logs
     * @param splitStart the start offset of the split, used to locate a skipped row in logs
     */
    RowParseErrorHandler(ParseErrorHandleWay way, String file, long splitStart) {
        this.skipEnabled = way == ParseErrorHandleWay.SKIP;
        this.file = file;
        this.splitStart = splitStart;
    }

    /** Counts one record that is about to be converted into a row. */
    void recordRead() {
        recordCount++;
    }

    /**
     * Called when the conversion of the current record failed.
     *
     * @param cause the failure of the conversion step only; failures of any other step must not be
     *     passed here
     * @return true if the record is skipped, false if the caller must fail the task
     */
    boolean skip(Exception cause) {
        if (!skipEnabled || !isRowScopeFailure(cause)) {
            return false;
        }
        skippedCount++;
        if (skippedCount <= MAX_DETAIL_LOGS) {
            log.warn(
                    "Skip a row that failed to parse: file={}, splitStart={}, rowOrdinal={}, "
                            + "exception={}",
                    file,
                    splitStart,
                    recordCount,
                    cause.getClass().getName());
        }
        return true;
    }

    /** Logs the per-split summary. It is only logged when at least one row was skipped. */
    void logSummary() {
        if (skippedCount == 0) {
            return;
        }
        log.warn(
                "Skipped {} of {} rows (emitted {}) because they failed to parse: file={}, "
                        + "splitStart={}. Details are logged for the first {} skipped rows only.",
                skippedCount,
                recordCount,
                recordCount - skippedCount,
                file,
                splitStart,
                MAX_DETAIL_LOGS);
    }

    /**
     * A conversion that fails because the schema asks for a data type the reader cannot handle is a
     * configuration problem that would repeat for every row, not a bad row, so it stays fatal.
     */
    private static boolean isRowScopeFailure(Exception cause) {
        if (cause instanceof SeaTunnelRuntimeException) {
            // the format modules use both the current and the deprecated error code
            SeaTunnelErrorCode code = ((SeaTunnelRuntimeException) cause).getSeaTunnelErrorCode();
            return code != CommonErrorCode.UNSUPPORTED_DATA_TYPE
                    && code != CommonErrorCodeDeprecated.UNSUPPORTED_DATA_TYPE;
        }
        return true;
    }
}
