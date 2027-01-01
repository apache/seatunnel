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

package org.apache.seatunnel.connectors.seatunnel.salesforce.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;

import lombok.Getter;

import java.io.Serializable;

/**
 * Validates the opt-in CDC contract without changing historical Bulk API configuration.
 *
 * <p>A concrete replay ID or the retained-event policy is required to reconnect without a
 * latest-position fallback.
 */
@Getter
public final class SalesforceCdcConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private final SalesforceParameters parameters;
    private final String channel;
    private final long replayId;
    private final int maxRetries;
    private final long retryIntervalMs;

    public SalesforceCdcConfig(ReadonlyConfig config) {
        parameters = new SalesforceParameters();
        parameters.buildWithConfig(config);
        SalesforceSinkConfig.validateInstanceUrl(parameters.getInstanceUrl());
        if (!parameters.getApiVersion().matches("v[0-9]+\\.[0-9]+")
                || parameters.getRequestTimeoutMs() < 1000) {
            throw new IllegalArgumentException(
                    "CDC requires a valid api_version and request_timeout_ms >= 1000");
        }
        if (config.getOptional(SalesforceSourceOptions.OBJECT_NAME).isPresent()
                || config.getOptional(ConnectorCommonOptions.TABLE_CONFIGS).isPresent()
                || config.getOptional(SalesforceSourceOptions.FILTER).isPresent()
                || config.getOptional(ConnectorCommonOptions.SCHEMA).isPresent()) {
            throw new IllegalArgumentException(
                    "CDC uses a fixed event schema; object_name, tables_configs, filter and schema are batch-only");
        }
        channel = config.get(SalesforceCdcSourceOptions.CDC_CHANNEL);
        if (!channel.matches("/data/[A-Za-z][A-Za-z0-9_]*")
                || !(channel.endsWith("ChangeEvent")
                        || channel.equals("/data/ChangeEvents")
                        || channel.endsWith("__chn"))) {
            throw new IllegalArgumentException("cdc_channel must identify one /data/ CDC channel");
        }
        replayId = config.get(SalesforceCdcSourceOptions.CDC_REPLAY_ID);
        if (replayId < 0 && replayId != -2) {
            throw new IllegalArgumentException(
                    "cdc_replay_id must be -2 or nonnegative; latest (-1) cannot safely reconnect before the first event");
        }
        maxRetries = config.get(SalesforceCdcSourceOptions.CDC_MAX_RETRIES);
        retryIntervalMs = config.get(SalesforceCdcSourceOptions.CDC_RETRY_INTERVAL_MS);
        if (maxRetries < 0 || maxRetries > 100 || retryIntervalMs < 1 || retryIntervalMs > 60000) {
            throw new IllegalArgumentException(
                    "cdc_max_retries must be 0..100 and cdc_retry_interval_ms must be 1..60000");
        }
    }
}
