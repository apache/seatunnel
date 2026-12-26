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

package org.apache.seatunnel.connectors.seatunnel.slack.source;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitSource;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;

import java.util.Collections;
import java.util.List;

/** Bounded Slack discovery and conversation history source. */
public class SlackSource extends AbstractSingleSplitSource<SeaTunnelRow> {

    private final SlackSourceConfig config;
    private final SlackHistorySourceConfig history;

    public SlackSource(ReadonlyConfig options) {
        if (options.getSourceMap().containsKey(SlackHistorySourceOptions.CHANNELS.key())) {
            SlackSourceConfig.validateOptions(options, SlackSourceFactory.historyRule());
            this.history = new SlackHistorySourceConfig(options);
            this.config = null;
        } else {
            this.history = null;
            this.config = new SlackSourceConfig(options);
        }
    }

    @Override
    public String getPluginName() {
        return "Slack";
    }

    @Override
    public Boundedness getBoundedness() {
        return Boundedness.BOUNDED;
    }

    @Override
    public void setJobContext(JobContext context) {
        if (history == null && context.getJobMode() != JobMode.BATCH) {
            throw SlackSourceConfig.failure("Slack source supports BATCH only");
        }
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        if (history != null) {
            return historyTables();
        }
        TableSchema.Builder schema = TableSchema.builder();
        if (config.resource == SlackSourceConfig.Resource.CONVERSATIONS) {
            addColumn(schema, "id", BasicType.STRING_TYPE, false);
            addColumn(schema, "name", BasicType.STRING_TYPE, true);
            addColumn(schema, "is_channel", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "is_group", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "is_im", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "is_mpim", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "is_private", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "is_archived", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "created", BasicType.LONG_TYPE, true);
            addColumn(schema, "updated", BasicType.LONG_TYPE, true);
            addColumn(schema, "creator", BasicType.STRING_TYPE, true);
            addColumn(schema, "num_members", BasicType.INT_TYPE, true);
            addColumn(schema, "topic", BasicType.STRING_TYPE, true);
            addColumn(schema, "purpose", BasicType.STRING_TYPE, true);
            if (config.includeRawJson) {
                addColumn(schema, "raw_json", BasicType.STRING_TYPE, false);
            }
        } else {
            addColumn(schema, "id", BasicType.STRING_TYPE, false);
            addColumn(schema, "team_id", BasicType.STRING_TYPE, true);
            addColumn(schema, "name", BasicType.STRING_TYPE, true);
            addColumn(schema, "real_name", BasicType.STRING_TYPE, true);
            addColumn(schema, "display_name", BasicType.STRING_TYPE, true);
            addColumn(schema, "email", BasicType.STRING_TYPE, true);
            addColumn(schema, "is_admin", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "is_owner", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "is_bot", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "deleted", BasicType.BOOLEAN_TYPE, true);
            addColumn(schema, "tz", BasicType.STRING_TYPE, true);
            addColumn(schema, "updated", BasicType.LONG_TYPE, true);
            if (config.includeRawJson) {
                addColumn(schema, "raw_json", BasicType.STRING_TYPE, false);
            }
        }
        return Collections.singletonList(
                CatalogTable.of(
                        TableIdentifier.of("Slack", TablePath.DEFAULT),
                        schema.build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        null));
    }

    private static List<CatalogTable> historyTables() {
        TableSchema.Builder schema = TableSchema.builder();
        for (String field :
                new String[] {
                    "channel_id", "ts", "thread_ts", "user", "text", "type", "subtype", "raw_json"
                }) {
            schema.column(
                    PhysicalColumn.of(
                            field,
                            BasicType.STRING_TYPE,
                            0,
                            !field.equals("channel_id")
                                    && !field.equals("ts")
                                    && !field.equals("raw_json"),
                            null,
                            null));
        }
        return Collections.singletonList(
                CatalogTable.of(
                        TableIdentifier.of("default", "default", "slack_history"),
                        schema.build(),
                        Collections.emptyMap(),
                        Collections.emptyList(),
                        "Bounded Slack conversation history"));
    }

    private static void addColumn(
            TableSchema.Builder schema, String name, SeaTunnelDataType<?> type, boolean nullable) {
        schema.column(PhysicalColumn.of(name, type, 0, nullable, null, null));
    }

    @Override
    public AbstractSingleSplitReader<SeaTunnelRow> createReader(SingleSplitReaderContext context) {
        return history == null
                ? new SlackSourceReader(config, context)
                : new SlackHistorySourceReader(history, context);
    }
}
