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

package org.apache.seatunnel.connectors.seatunnel.salesforce.source;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;
import org.apache.seatunnel.connectors.seatunnel.salesforce.config.SalesforceCdcSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.salesforce.config.SalesforceParameters;
import org.apache.seatunnel.connectors.seatunnel.salesforce.config.SalesforceSourceOptions;

import com.google.auto.service.AutoService;

import java.io.Serializable;

@AutoService(Factory.class)
public class SalesforceSourceFactory implements TableSourceFactory {

    @Override
    public String factoryIdentifier() {
        return "Salesforce";
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(
                        SalesforceSourceOptions.CLIENT_ID,
                        SalesforceSourceOptions.CLIENT_SECRET,
                        SalesforceSourceOptions.USERNAME,
                        SalesforceSourceOptions.PASSWORD,
                        SalesforceSourceOptions.INSTANCE_URL)
                .optional(SalesforceSourceOptions.CDC)
                .conditionalRule(
                        SalesforceSourceOptions.CDC,
                        false,
                        OptionRule.builder()
                                .exclusive(
                                        SalesforceSourceOptions.OBJECT_NAME,
                                        ConnectorCommonOptions.TABLE_CONFIGS)
                                .build())
                .conditional(
                        SalesforceSourceOptions.CDC, true, SalesforceCdcSourceOptions.CDC_CHANNEL)
                .optional(
                        SalesforceCdcSourceOptions.CDC_REPLAY_ID,
                        SalesforceCdcSourceOptions.CDC_MAX_RETRIES,
                        SalesforceCdcSourceOptions.CDC_RETRY_INTERVAL_MS,
                        SalesforceSourceOptions.SECURITY_TOKEN,
                        SalesforceSourceOptions.API_VERSION,
                        SalesforceSourceOptions.FILTER,
                        SalesforceSourceOptions.REQUEST_TIMEOUT_MS,
                        SalesforceSourceOptions.POLL_INTERVAL_MS,
                        SalesforceSourceOptions.JOB_COMPLETION_TIMEOUT_MS)
                .build();
    }

    @Override
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        // CDC uses a fixed event schema and must never call the batch object discovery API.
        if (context.getOptions().get(SalesforceSourceOptions.CDC)) {
            return () ->
                    (SeaTunnelSource<T, SplitT, StateT>)
                            new SalesforceCdcSource(context.getOptions());
        }
        SalesforceParameters params = new SalesforceParameters();
        params.buildWithConfig(context.getOptions());
        return () ->
                (SeaTunnelSource<T, SplitT, StateT>)
                        new SalesforceSource(params, context.getOptions());
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return SalesforceSource.class;
    }
}
