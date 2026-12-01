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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;

import com.google.auto.service.AutoService;

import java.io.Serializable;

import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.ACTIVITY_LOOKBACK;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.CONNECT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.DEADLINE;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.DOMAINS;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.MESSAGE_LOOKBACK;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.PREVIOUS_WATERMARK;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.READ_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.REGION;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.TOKEN;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOSourceOptions.TRUST;

/**
 * Registers the bounded CustomerIO V2 table source.
 *
 * <p>The option rule and distribution mapping use the same public source identity.
 */
@AutoService(Factory.class)
public final class CustomerIOSourceFactory implements TableSourceFactory {
    @Override
    public String factoryIdentifier() {
        return CustomerIOSource.IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(TOKEN, RESOURCE)
                .optional(
                        REGION,
                        DOMAINS,
                        MESSAGE_LOOKBACK,
                        ACTIVITY_LOOKBACK,
                        START_DATE,
                        END_DATE,
                        PREVIOUS_WATERMARK,
                        PAGE_SIZE,
                        MAX_PAGES,
                        CONNECT_TIMEOUT,
                        READ_TIMEOUT,
                        DEADLINE,
                        ATTEMPTS,
                        MAX_BYTES,
                        TRUST)
                .build();
    }

    /**
     * Validates credentials and the resource before any HTTPS request.
     *
     * @param context the engine's connector factory context
     * @return the selected bounded resource
     */
    @Override
    @SuppressWarnings("unchecked")
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        CustomerIOSourceConfig config = new CustomerIOSourceConfig(context.getOptions());
        return () -> (SeaTunnelSource<T, SplitT, StateT>) new CustomerIOSource(config);
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return CustomerIOSource.class;
    }
}
