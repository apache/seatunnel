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

package org.apache.seatunnel.connectors.seatunnel.chroma;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import com.google.auto.service.AutoService;

/**
 * Registers the Chroma vector sink and maps SeaTunnel catalog fields to document inputs. Connecting
 * and mutation are deferred to the sink writer.
 */
@AutoService(Factory.class)
public final class ChromaSinkFactory
        implements TableSinkFactory<SeaTunnelRow, ChromaSink.State, Void, Void> {
    @Override
    public String factoryIdentifier() {
        return ChromaSink.IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(
                        ChromaSinkOptions.ENDPOINT,
                        ChromaSinkOptions.COLLECTION,
                        ChromaSinkOptions.EMBEDDING_MODE)
                .optional(
                        ChromaSinkOptions.TOKEN,
                        ChromaSinkOptions.USERNAME,
                        ChromaSinkOptions.PASSWORD,
                        ChromaSinkOptions.TENANT,
                        ChromaSinkOptions.DATABASE,
                        ChromaSinkOptions.BATCH_SIZE,
                        ChromaSinkOptions.TLS_TRUST_CERTIFICATE,
                        ChromaSinkOptions.MODE,
                        ChromaSinkOptions.NAMESPACE,
                        ChromaSinkOptions.STREAM,
                        ChromaSinkOptions.NAMESPACE_FIELD,
                        ChromaSinkOptions.STREAM_FIELD,
                        ChromaSinkOptions.PRIMARY_KEYS,
                        ChromaSinkOptions.TEXT_FIELDS,
                        ChromaSinkOptions.METADATA_FIELDS,
                        ChromaSinkOptions.FIELD_NAME_MAPPINGS,
                        ChromaSinkOptions.OMIT_RAW_TEXT,
                        ChromaSinkOptions.SPLITTER,
                        ChromaSinkOptions.SEPARATORS,
                        ChromaSinkOptions.KEEP_SEPARATOR,
                        ChromaSinkOptions.MARKDOWN_LEVEL,
                        ChromaSinkOptions.CODE_LANGUAGE,
                        ChromaSinkOptions.CHUNK_SIZE,
                        ChromaSinkOptions.CHUNK_OVERLAP,
                        ChromaSinkOptions.TOKENIZER_DATA_FILE,
                        ChromaSinkOptions.EMBEDDING_TOKEN,
                        ChromaSinkOptions.EMBEDDING_URL,
                        ChromaSinkOptions.EMBEDDING_MODEL,
                        ChromaSinkOptions.EMBEDDING_DEPLOYMENT,
                        ChromaSinkOptions.EMBEDDING_FIELD,
                        ChromaSinkOptions.EMBEDDING_DIMENSIONS,
                        ChromaSinkOptions.MAX_ROW_BYTES,
                        ChromaSinkOptions.MAX_BUFFER_BYTES,
                        ChromaSinkOptions.MAX_BODY_BYTES,
                        ChromaSinkOptions.MAX_CHUNKS_PER_ROW,
                        ChromaSinkOptions.CONNECT_TIMEOUT,
                        ChromaSinkOptions.READ_TIMEOUT,
                        ChromaSinkOptions.REQUEST_TIMEOUT,
                        ChromaSinkOptions.FLUSH_TIMEOUT,
                        ChromaSinkOptions.MAX_ATTEMPTS)
                .build();
    }

    @Override
    public TableSink<SeaTunnelRow, ChromaSink.State, Void, Void> createSink(
            TableSinkFactoryContext context) {
        CatalogTable input = context.getCatalogTable();
        ChromaConfig options = new ChromaConfig(context.getOptions(), input.getTablePath());
        return () -> new ChromaSink(options, input);
    }
}
