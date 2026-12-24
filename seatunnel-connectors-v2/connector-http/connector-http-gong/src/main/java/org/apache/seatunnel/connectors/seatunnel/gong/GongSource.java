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

package org.apache.seatunnel.connectors.seatunnel.gong;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.gong.config.GongSourceParameter;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpPaginationType;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.http.config.JsonField;
import org.apache.seatunnel.connectors.seatunnel.http.config.PageInfo;
import org.apache.seatunnel.connectors.seatunnel.http.exception.HttpConnectorException;
import org.apache.seatunnel.connectors.seatunnel.http.source.HttpSource;
import org.apache.seatunnel.format.json.JsonDeserializationSchema;

import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Gong calls source. Reuses {@link HttpSource}, but after super(pluginConfig) replaces the schema,
 * JSONPath fields and paging so the fixed Gong call columns and cursor pagination
 * ("records.cursor") are used instead of user-supplied config.
 */
@Slf4j
public class GongSource extends HttpSource {
    private final GongSourceParameter gongSourceParameter = new GongSourceParameter();

    public GongSource(ReadonlyConfig pluginConfig) {
        super(pluginConfig);
        gongSourceParameter.buildWithConfig(pluginConfig);

        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("id", "$.calls[*].id");
        fields.put("url", "$.calls[*].url");
        fields.put("title", "$.calls[*].title");
        fields.put("scheduled", "$.calls[*].scheduled");
        fields.put("started", "$.calls[*].started");
        fields.put("duration", "$.calls[*].duration");
        fields.put("primary_user_id", "$.calls[*].primaryUserId");
        fields.put("direction", "$.calls[*].direction");
        fields.put("system", "$.calls[*].system");
        fields.put("scope", "$.calls[*].scope");
        fields.put("media", "$.calls[*].media");
        fields.put("language", "$.calls[*].language");
        fields.put("workspace_id", "$.calls[*].workspaceId");
        fields.put("sdr_disposition", "$.calls[*].sdrDisposition");
        fields.put("client_unique_id", "$.calls[*].clientUniqueId");
        fields.put("custom_data", "$.calls[*].customData");
        fields.put("purpose", "$.calls[*].purpose");
        fields.put("meeting_url", "$.calls[*].meetingUrl");
        fields.put("is_private", "$.calls[*].isPrivate");

        Map<String, SeaTunnelDataType<?>> types = new LinkedHashMap<>();
        types.put("id", BasicType.STRING_TYPE);
        types.put("url", BasicType.STRING_TYPE);
        types.put("title", BasicType.STRING_TYPE);
        types.put("scheduled", LocalTimeType.OFFSET_DATE_TIME_TYPE);
        types.put("started", LocalTimeType.OFFSET_DATE_TIME_TYPE);
        types.put("duration", BasicType.LONG_TYPE);
        types.put("primary_user_id", BasicType.STRING_TYPE);
        types.put("direction", BasicType.STRING_TYPE);
        types.put("system", BasicType.STRING_TYPE);
        types.put("scope", BasicType.STRING_TYPE);
        types.put("media", BasicType.STRING_TYPE);
        types.put("language", BasicType.STRING_TYPE);
        types.put("workspace_id", BasicType.STRING_TYPE);
        types.put("sdr_disposition", BasicType.STRING_TYPE);
        types.put("client_unique_id", BasicType.STRING_TYPE);
        types.put("custom_data", BasicType.STRING_TYPE);
        types.put("purpose", BasicType.STRING_TYPE);
        types.put("meeting_url", BasicType.STRING_TYPE);
        types.put("is_private", BasicType.BOOLEAN_TYPE);

        TableSchema.Builder schema = TableSchema.builder();
        fields.keySet()
                .forEach(
                        c ->
                                schema.column(
                                        PhysicalColumn.of(c, types.get(c), 0, true, null, null)));
        this.catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("Gong", TablePath.DEFAULT),
                        schema.build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        null);
        this.deserializationSchema = new JsonDeserializationSchema(catalogTable, false, false);
        this.jsonField = JsonField.builder().fields(fields).build();

        PageInfo info = new PageInfo();
        info.setPageType(HttpPaginationType.CURSOR.getCode());
        info.setPageCursorFieldName("cursor");
        info.setPageCursorResponseField("$.records.cursor");
        info.setPageIndex(HttpSourceOptions.START_PAGE_NUMBER.defaultValue());
        info.setBatchSize(HttpSourceOptions.BATCH_SIZE.defaultValue());
        info.setTotalPageSize(HttpSourceOptions.TOTAL_PAGE_SIZE.defaultValue());
        info.setUsePlaceholderReplacement(false);
        this.pageInfo = info;
    }

    @Override
    public AbstractSingleSplitReader<SeaTunnelRow> createReader(
            SingleSplitReaderContext readerContext) throws Exception {
        return new GongSourceReader(
                this.gongSourceParameter,
                readerContext,
                this.deserializationSchema,
                jsonField,
                contentField,
                pageInfo);
    }

    @Override
    public String getPluginName() {
        return "Gong";
    }

    @Override
    public Boundedness getBoundedness() {
        if (JobMode.STREAMING.equals(jobContext.getJobMode())) {
            throw new HttpConnectorException(
                    CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                    "Gong source only supports batch mode.");
        }
        return Boundedness.BOUNDED;
    }
}
