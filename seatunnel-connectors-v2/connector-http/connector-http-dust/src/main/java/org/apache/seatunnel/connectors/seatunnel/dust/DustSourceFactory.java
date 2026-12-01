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

package org.apache.seatunnel.connectors.seatunnel.dust;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;

import com.google.auto.service.AutoService;

import java.io.Serializable;

import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.MAX_DAYS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.MAX_ROWS_PER_EXPORT;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.REGION;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.dust.DustSourceOptions.WORKSPACE_ID;

/**
 * Registers the bounded Dust V2 table source.
 *
 * <p>The option rule and distribution mapping use the same public source identity.
 */
@AutoService(Factory.class)
public final class DustSourceFactory implements TableSourceFactory {
    @Override
    public String factoryIdentifier() {
        return DustSource.IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(TOKEN, WORKSPACE_ID, RESOURCE, START_DATE)
                .optional(
                        REGION,
                        END_DATE,
                        MAX_ROWS_PER_EXPORT,
                        MAX_DAYS,
                        CONNECT_TIMEOUT_MS,
                        READ_TIMEOUT_MS,
                        REQUEST_DEADLINE_MS,
                        MAX_ATTEMPTS,
                        MAX_RESPONSE_BYTES,
                        TLS_TRUST_CERTIFICATE)
                .build();
    }

    /**
     * Validates the credential and requested scope before any HTTPS request.
     *
     * @param context the engine's connector factory context
     * @return the selected bounded resource
     */
    @Override
    @SuppressWarnings("unchecked")
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        DustConfig config = new DustConfig(context.getOptions());
        return () -> (SeaTunnelSource<T, SplitT, StateT>) new DustSource(config);
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return DustSource.class;
    }
}
