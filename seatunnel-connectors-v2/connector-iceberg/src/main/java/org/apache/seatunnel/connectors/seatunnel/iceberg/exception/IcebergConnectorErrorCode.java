/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.iceberg.exception;

import org.apache.seatunnel.common.exception.SeaTunnelErrorCode;

public enum IcebergConnectorErrorCode implements SeaTunnelErrorCode {
    FILE_SCAN_SPLIT_FAILED("ICEBERG-01", "File Scan Split failed"),
    INVALID_STARTING_RECORD_OFFSET("ICEBERG-02", "Invalid starting record offset"),
    UNSUPPORTED_TABLE_FORMAT_VERSION("ICEBERG-03", "Unsupported Iceberg table format version"),
    UNSUPPORTED_WRITE_FOR_TABLE_FORMAT_VERSION(
            "ICEBERG-04", "Unsupported write mode for the Iceberg table format version"),
    INVALID_COMMIT_GROUP("ICEBERG-05", "Invalid Iceberg commit group"),
    COMMIT_PUBLICATION_STATE_UNCERTAIN(
            "ICEBERG-06", "Iceberg commit publication state is uncertain"),
    CONCURRENT_COMMIT_CONFLICT(
            "ICEBERG-07", "Concurrent commits conflict with the Iceberg overwrite");

    private final String code;
    private final String description;

    IcebergConnectorErrorCode(String code, String description) {
        this.code = code;
        this.description = description;
    }

    @Override
    public String getCode() {
        return this.code;
    }

    @Override
    public String getDescription() {
        return this.description;
    }
}
