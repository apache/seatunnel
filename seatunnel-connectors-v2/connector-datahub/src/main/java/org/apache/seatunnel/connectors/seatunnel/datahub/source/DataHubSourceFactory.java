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

package org.apache.seatunnel.connectors.seatunnel.datahub.source;

import org.apache.seatunnel.api.configuration.util.Conditions;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;

import com.google.auto.service.AutoService;

import java.io.Serializable;

import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.ACCESS_ID;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.ACCESS_KEY;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.ENDPOINT;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.PROJECT;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSinkOptions.TOPIC;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.END_SEQUENCE;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.FETCH_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.SHARD_ID;
import static org.apache.seatunnel.connectors.seatunnel.datahub.config.DataHubSourceOptions.START_SEQUENCE;

/**
 * Registers the read direction for the existing connector identity and validates its options.
 *
 * <p>Using the sink's existing identity lets the plugin manager use the same packaged SDK for both
 * directions.
 */
@AutoService(Factory.class)
public class DataHubSourceFactory implements TableSourceFactory {
    @Override
    public String factoryIdentifier() {
        return "DataHub";
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(ENDPOINT, Conditions.notBlank(ENDPOINT))
                .required(ACCESS_ID, Conditions.notBlank(ACCESS_ID))
                .required(ACCESS_KEY, Conditions.notBlank(ACCESS_KEY))
                .required(PROJECT, Conditions.notBlank(PROJECT))
                .required(TOPIC, Conditions.notBlank(TOPIC))
                .required(SHARD_ID, Conditions.notBlank(SHARD_ID))
                .required(START_SEQUENCE, END_SEQUENCE, ConnectorCommonOptions.SCHEMA)
                .optional(TIMEOUT, FETCH_SIZE)
                .build();
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        return () -> (SeaTunnelSource<T, SplitT, StateT>) new DataHubSource(context.getOptions());
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return DataHubSource.class;
    }
}
