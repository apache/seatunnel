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

package org.apache.seatunnel.connectors.seatunnel.monday;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitSource;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.format.json.JsonDeserializationSchema;

import java.util.Collections;
import java.util.List;

/** A bounded, single-split scan of the items on one monday.com board. */
public class MondaySource extends AbstractSingleSplitSource<SeaTunnelRow> {
    private final String token;
    private final String boardId;
    private final int pageSize;
    private final CatalogTable table =
            CatalogTableUtil.getCatalogTable(
                    MondaySourceFactory.ID,
                    new SeaTunnelRowType(
                            new String[] {
                                "board_id", "item_id", "name", "updated_at", "column_values"
                            },
                            new BasicType<?>[] {
                                BasicType.STRING_TYPE,
                                BasicType.STRING_TYPE,
                                BasicType.STRING_TYPE,
                                BasicType.STRING_TYPE,
                                BasicType.STRING_TYPE
                            }));

    public MondaySource(ReadonlyConfig config) {
        token = config.get(MondaySourceOptions.TOKEN);
        boardId = config.get(MondaySourceOptions.BOARD_ID);
        pageSize = config.get(MondaySourceOptions.PAGE_SIZE);
        if (isBlank(token) || token.chars().anyMatch(Character::isISOControl)) {
            throw new HttpConnectorException(
                    HttpConnectorErrorCode.CONFIG_VALIDATION_FAILED,
                    "Monday token must be non-blank and contain no control characters");
        }
        if (boardId == null || !boardId.matches("[1-9][0-9]*")) {
            throw new HttpConnectorException(
                    HttpConnectorErrorCode.CONFIG_VALIDATION_FAILED,
                    "Monday board_id must be a positive integer");
        }
        if (pageSize < 1 || pageSize > 500) {
            throw new HttpConnectorException(
                    HttpConnectorErrorCode.CONFIG_VALIDATION_FAILED,
                    "Monday page_size must be between 1 and 500");
        }
    }

    static boolean isBlank(String value) {
        return value == null
                || value.chars()
                        .allMatch(c -> Character.isWhitespace(c) || Character.isSpaceChar(c));
    }

    @Override
    public String getPluginName() {
        return MondaySourceFactory.ID;
    }

    @Override
    public void setJobContext(JobContext context) {
        if (JobMode.STREAMING.equals(context.getJobMode())) {
            throw new HttpConnectorException(
                    HttpConnectorErrorCode.CONFIG_VALIDATION_FAILED,
                    "Monday supports batch mode only");
        }
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return Collections.singletonList(table);
    }

    /** Each reader starts from page one, including after a restart. */
    @Override
    public MondaySourceReader createReader(SingleSplitReaderContext context) {
        return new MondaySourceReader(
                context,
                table,
                new JsonDeserializationSchema(table, false, false),
                boardId,
                token,
                pageSize);
    }
}
