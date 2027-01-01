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

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

/**
 * Subscription and replay settings used only by the CDC source. The shared factory selects this
 * source before resolving the batch object schema.
 */
public final class SalesforceCdcSourceOptions {
    private SalesforceCdcSourceOptions() {}

    public static final Option<String> CDC_CHANNEL =
            Options.key("cdc_channel")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("One CDC channel, for example /data/AccountChangeEvent.");

    /**
     * -2 avoids losing events on reconnect before the first concrete replay ID is received.
     *
     * <p>This policy only covers the server's retention window and is not a durable timestamp.
     */
    public static final Option<Long> CDC_REPLAY_ID =
            Options.key("cdc_replay_id")
                    .longType()
                    .defaultValue(-2L)
                    .withDescription(
                            "Initial replay ID: -2 for all retained events, or a nonnegative ID. Checkpoint state takes precedence.");

    public static final Option<Integer> CDC_MAX_RETRIES =
            Options.key("cdc_max_retries")
                    .intType()
                    .defaultValue(5)
                    .withDescription(
                            "Maximum consecutive reconnect attempts after transient failures.");

    public static final Option<Long> CDC_RETRY_INTERVAL_MS =
            Options.key("cdc_retry_interval_ms")
                    .longType()
                    .defaultValue(1000L)
                    .withDescription(
                            "Minimum delay between CDC polls and reconnect attempts in milliseconds.");
}
