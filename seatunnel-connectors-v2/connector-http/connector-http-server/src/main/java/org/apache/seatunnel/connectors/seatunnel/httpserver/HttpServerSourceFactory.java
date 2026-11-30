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

package org.apache.seatunnel.connectors.seatunnel.httpserver;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;

import com.google.auto.service.AutoService;

import java.io.Serializable;

import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.ACK_MODE;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.ACK_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.BIND_ADDRESS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.FORMAT;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_BUFFER_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_CONCURRENT_REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_PENDING_REQUESTS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_RECENT_RECEIPTS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.MAX_REQUEST_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.PASSWORD;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.PATH;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.PORT;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.TLS_KEYSTORE_PATH;
import static org.apache.seatunnel.connectors.seatunnel.httpserver.HttpServerSourceOptions.TOKEN;

/**
 * Registers the worker-local HttpServer V2 table source.
 *
 * <p>The option rule and distribution mapping use the same public source identity.
 */
@AutoService(Factory.class)
public final class HttpServerSourceFactory implements TableSourceFactory {
    @Override
    public String factoryIdentifier() {
        return HttpServerSource.IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(PORT)
                .optional(
                        BIND_ADDRESS,
                        PATH,
                        FORMAT,
                        ACK_MODE,
                        TOKEN,
                        TLS_KEYSTORE_PATH,
                        PASSWORD,
                        MAX_REQUEST_BYTES,
                        MAX_PENDING_REQUESTS,
                        MAX_BUFFER_BYTES,
                        MAX_CONCURRENT_REQUESTS,
                        READ_TIMEOUT_MS,
                        ACK_TIMEOUT_MS,
                        MAX_RECENT_RECEIPTS)
                .build();
    }

    /**
     * Validates the configured listener, authentication and bounds before it can bind.
     *
     * @param context the engine's connector factory context
     * @return the worker-local unbounded source
     */
    @Override
    @SuppressWarnings("unchecked")
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        HttpServerConfig config = new HttpServerConfig(context.getOptions());
        return () -> (SeaTunnelSource<T, SplitT, StateT>) new HttpServerSource(config);
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return HttpServerSource.class;
    }
}
