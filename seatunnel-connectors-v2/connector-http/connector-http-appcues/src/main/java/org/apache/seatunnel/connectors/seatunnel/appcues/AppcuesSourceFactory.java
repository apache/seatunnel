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

package org.apache.seatunnel.connectors.seatunnel.appcues;

import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.connector.TableSource;
import org.apache.seatunnel.api.table.factory.Factory;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.api.table.factory.TableSourceFactoryContext;

import com.google.auto.service.AutoService;

import java.io.Serializable;

/**
 * Registers the Appcues table source and validates its read configuration before network access.
 * The single bounded reader receives its frozen date window from the coordinator.
 */
@AutoService(Factory.class)
public final class AppcuesSourceFactory implements TableSourceFactory {
    @Override
    public String factoryIdentifier() {
        return AppcuesSource.IDENTIFIER;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(
                        AppcuesSourceOptions.USERNAME,
                        AppcuesSourceOptions.PASSWORD,
                        AppcuesSourceOptions.ACCOUNT_ID,
                        AppcuesSourceOptions.START_DATE)
                .optional(
                        AppcuesSourceOptions.END_DATE,
                        AppcuesSourceOptions.RESOURCES,
                        AppcuesSourceOptions.API_URL,
                        AppcuesSourceOptions.MAX_RECORDS,
                        AppcuesSourceOptions.MAX_RESPONSE,
                        AppcuesSourceOptions.CONNECT_TIMEOUT,
                        AppcuesSourceOptions.READ_TIMEOUT,
                        AppcuesSourceOptions.REQUEST_TIMEOUT,
                        AppcuesSourceOptions.MAX_ATTEMPTS)
                .build();
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        AppcuesSource source = new AppcuesSource(new AppcuesConfig(context.getOptions()));
        return () -> (SeaTunnelSource<T, SplitT, StateT>) source;
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return AppcuesSource.class;
    }
}
