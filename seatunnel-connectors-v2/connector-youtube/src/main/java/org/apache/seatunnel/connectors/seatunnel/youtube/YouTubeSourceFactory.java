/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.youtube;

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
 * The per-resource required options (channel_id / playlist_id / start_date) are enforced by the
 * config layer, which knows the resource; the rule here marks only the always-required options.
 */
@AutoService(Factory.class)
public class YouTubeSourceFactory implements TableSourceFactory {
    @Override
    public String factoryIdentifier() {
        return YouTubeSource.PLUGIN_NAME;
    }

    @Override
    public OptionRule optionRule() {
        return OptionRule.builder()
                .required(YouTubeSourceOptions.API_KEY, YouTubeSourceOptions.RESOURCE)
                .optional(
                        YouTubeSourceOptions.CHANNEL_ID,
                        YouTubeSourceOptions.PLAYLIST_ID,
                        YouTubeSourceOptions.START_DATE,
                        YouTubeSourceOptions.END_DATE,
                        YouTubeSourceOptions.PAGE_SIZE,
                        YouTubeSourceOptions.MAX_RECORDS,
                        YouTubeSourceOptions.TIMEOUT,
                        YouTubeSourceOptions.RETRIES,
                        YouTubeSourceOptions.BASE_URL,
                        YouTubeSourceOptions.ALLOW_INSECURE_URL)
                .build();
    }

    @Override
    public <T, SplitT extends SourceSplit, StateT extends Serializable>
            TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
        YouTubeSource source = new YouTubeSource(context.getOptions());
        return () -> (SeaTunnelSource<T, SplitT, StateT>) source;
    }

    @Override
    public Class<? extends SeaTunnelSource> getSourceClass() {
        return YouTubeSource.class;
    }
}
