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

package org.apache.seatunnel.connectors.seatunnel.astra;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import com.google.auto.service.AutoService;

/**
 * Registers the Astra DB vector sink and maps SeaTunnel catalog fields to document inputs.
 * Connecting and mutation are deferred to the sink writer.
 */
@AutoService(Factory.class)
public final class AstraSinkFactory
        implements TableSinkFactory<SeaTunnelRow, AstraSink.State, Void, Void> {
    @Override
    public String factoryIdentifier() {
        return AstraSink.IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(
                        AstraSinkOptions.ENDPOINT,
                        AstraSinkOptions.TOKEN,
                        AstraSinkOptions.KEYSPACE,
                        AstraSinkOptions.COLLECTION,
                        AstraSinkOptions.EMBEDDING_MODE)
                .optional(
                        AstraSinkOptions.MODE,
                        AstraSinkOptions.NAMESPACE,
                        AstraSinkOptions.STREAM,
                        AstraSinkOptions.NAMESPACE_FIELD,
                        AstraSinkOptions.STREAM_FIELD,
                        AstraSinkOptions.PRIMARY_KEYS,
                        AstraSinkOptions.TEXT_FIELDS,
                        AstraSinkOptions.METADATA_FIELDS,
                        AstraSinkOptions.FIELD_NAME_MAPPINGS,
                        AstraSinkOptions.OMIT_RAW_TEXT,
                        AstraSinkOptions.SPLITTER,
                        AstraSinkOptions.SEPARATORS,
                        AstraSinkOptions.KEEP_SEPARATOR,
                        AstraSinkOptions.MARKDOWN_LEVEL,
                        AstraSinkOptions.CODE_LANGUAGE,
                        AstraSinkOptions.CHUNK_SIZE,
                        AstraSinkOptions.CHUNK_OVERLAP,
                        AstraSinkOptions.TOKENIZER_DATA_FILE,
                        AstraSinkOptions.EMBEDDING_TOKEN,
                        AstraSinkOptions.EMBEDDING_URL,
                        AstraSinkOptions.EMBEDDING_MODEL,
                        AstraSinkOptions.EMBEDDING_DEPLOYMENT,
                        AstraSinkOptions.EMBEDDING_FIELD,
                        AstraSinkOptions.EMBEDDING_DIMENSIONS,
                        AstraSinkOptions.MAX_ROW_BYTES,
                        AstraSinkOptions.MAX_BUFFER_BYTES,
                        AstraSinkOptions.MAX_BODY_BYTES,
                        AstraSinkOptions.MAX_CHUNKS_PER_ROW,
                        AstraSinkOptions.MAX_DELETE_REQUESTS,
                        AstraSinkOptions.CONNECT_TIMEOUT,
                        AstraSinkOptions.READ_TIMEOUT,
                        AstraSinkOptions.REQUEST_TIMEOUT,
                        AstraSinkOptions.FLUSH_TIMEOUT,
                        AstraSinkOptions.MAX_ATTEMPTS)
                .build();
    }

    @Override
    public TableSink<SeaTunnelRow, AstraSink.State, Void, Void> createSink(
            TableSinkFactoryContext context) {
        CatalogTable input = context.getCatalogTable();
        AstraConfig options = new AstraConfig(context.getOptions(), input.getTablePath());
        return () -> new AstraSink(options, input);
    }
}
