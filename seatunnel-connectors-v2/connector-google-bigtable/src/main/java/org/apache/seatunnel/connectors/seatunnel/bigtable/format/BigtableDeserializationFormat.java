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

package org.apache.seatunnel.connectors.seatunnel.bigtable.format;

import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.utils.DateTimeUtils;
import org.apache.seatunnel.common.utils.DateUtils;
import org.apache.seatunnel.common.utils.TimeUtils;
import org.apache.seatunnel.connectors.seatunnel.bigtable.exception.BigtableConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.bigtable.exception.BigtableConnectorException;

import com.google.protobuf.ByteString;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/**
 * Deserializes raw {@link ByteString} cell values returned by Bigtable into typed {@link
 * SeaTunnelRow} fields.
 *
 * <p>Numeric types are stored as big-endian binary; string-like types (DATE, TIME, TIMESTAMP,
 * DECIMAL, STRING) are stored as UTF-8 text, matching the encoding used by {@code
 * BigtableSinkWriter}.
 */
public class BigtableDeserializationFormat {

    private final DateTimeFormatter dateFormatter =
            DateTimeFormatter.ofPattern(DateUtils.Formatter.YYYY_MM_DD.getValue());
    private final DateTimeFormatter datetimeFormatter =
            DateTimeFormatter.ofPattern(DateTimeUtils.Formatter.YYYY_MM_DD_HH_MM_SS.getValue());
    private final DateTimeFormatter timeFormatter =
            DateTimeFormatter.ofPattern(TimeUtils.Formatter.HH_MM_SS.getValue());

    /**
     * Deserializes an array of raw cell bytes into a {@link SeaTunnelRow}.
     *
     * @param rawCells one entry per field in {@code rowType}; may be {@code null} for absent cells
     * @param rowType the target row schema
     * @return the deserialized row
     */
    public SeaTunnelRow deserialize(ByteString[] rawCells, SeaTunnelRowType rowType) {
        SeaTunnelRow row = new SeaTunnelRow(rowType.getTotalFields());
        for (int i = 0; i < rowType.getTotalFields(); i++) {
            SeaTunnelDataType<?> fieldType = rowType.getFieldType(i);
            row.setField(i, deserializeCell(fieldType, rawCells[i]));
        }
        return row;
    }

    private Object deserializeCell(SeaTunnelDataType<?> fieldType, ByteString cell) {
        if (cell == null || cell.isEmpty()) {
            return null;
        }
        switch (fieldType.getSqlType()) {
            case TINYINT:
                return cell.byteAt(0);
            case SMALLINT:
                return (short) ((cell.byteAt(0) & 0xFF) << 8 | (cell.byteAt(1) & 0xFF));
            case INT:
                return cell.asReadOnlyByteBuffer().getInt();
            case BIGINT:
                return cell.asReadOnlyByteBuffer().getLong();
            case FLOAT:
                return cell.asReadOnlyByteBuffer().getFloat();
            case DOUBLE:
                return cell.asReadOnlyByteBuffer().getDouble();
            case BOOLEAN:
                return cell.byteAt(0) != 0;
            case BYTES:
                // The returned array is owned by the row, so it must not be shared with the cell.
                return cell.toByteArray();
            case DECIMAL:
                String decStr = cell.toStringUtf8();
                try {
                    return new BigDecimal(decStr);
                } catch (NumberFormatException e) {
                    return new BigDecimal(cell.asReadOnlyByteBuffer().getFloat());
                }
            case DATE:
                return LocalDate.parse(cell.toStringUtf8(), dateFormatter);
            case TIME:
                return LocalTime.parse(cell.toStringUtf8(), timeFormatter);
            case TIMESTAMP:
                return LocalDateTime.parse(cell.toStringUtf8(), datetimeFormatter);
            case STRING:
                return cell.toStringUtf8();
            default:
                throw new BigtableConnectorException(
                        BigtableConnectorErrorCode.READ_FAILED,
                        "Unsupported data type: " + fieldType.getSqlType());
        }
    }
}
