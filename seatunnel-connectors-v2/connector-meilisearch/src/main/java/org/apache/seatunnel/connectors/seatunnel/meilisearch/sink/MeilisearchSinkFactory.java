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

package org.apache.seatunnel.connectors.seatunnel.meilisearch.sink;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;

import com.google.auto.service.AutoService;

@AutoService(Factory.class)
public class MeilisearchSinkFactory implements TableSinkFactory {
    static final Option<String> HOST =
            Options.key("host")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Base URL of the Meilisearch server.");
    static final Option<String> INDEX =
            Options.key("index")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Meilisearch index UID.");
    static final Option<String> PRIMARY_KEY =
            Options.key("primary_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Source field containing a stable document ID.");
    static final Option<String> API_KEY =
            Options.key("api_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Meilisearch API key with permission to write documents and read tasks.");
    static final Option<Integer> BATCH_SIZE =
            Options.key("batch_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Maximum documents in one indexing task.");
    static final Option<Integer> MAX_BATCH_BYTES =
            Options.key("max_batch_bytes")
                    .intType()
                    .defaultValue(5 * 1024 * 1024)
                    .withDescription(
                            "Maximum UTF-8 bytes in one JSON request, including array delimiters.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Maximum time in milliseconds to submit a batch and wait for its indexing task.");

    @Override
    public String factoryIdentifier() {
        return "Meilisearch";
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(HOST, INDEX, PRIMARY_KEY)
                .optional(API_KEY, BATCH_SIZE, MAX_BATCH_BYTES, TIMEOUT)
                .build();
    }

    @Override
    public TableSink createSink(TableSinkFactoryContext context) {
        ReadonlyConfig options = context.getOptions();
        return () -> new MeilisearchSink(context.getCatalogTable(), options);
    }
}
