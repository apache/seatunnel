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

package org.apache.seatunnel.connectors.seatunnel.datahub.config;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

/**
 * Options for selecting one stable sequence range and bounding the size of each fetch.
 *
 * <p>Keep these keys source-specific because the sink does not read or track offsets.
 */
public final class DataHubSourceOptions {
    private DataHubSourceOptions() {}

    public static final Option<String> SHARD_ID =
            Options.key("shard_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("DataHub shard to read.");

    public static final Option<Long> START_SEQUENCE =
            Options.key("start_sequence")
                    .longType()
                    .noDefaultValue()
                    .withDescription("First sequence number to read, inclusive.");

    public static final Option<Long> END_SEQUENCE =
            Options.key("end_sequence")
                    .longType()
                    .noDefaultValue()
                    .withDescription("Sequence number at which the range ends, exclusive.");

    public static final Option<Integer> FETCH_SIZE =
            Options.key("fetch_size")
                    .intType()
                    .defaultValue(500)
                    .withDescription("Maximum records requested in a page, from 1 to 1000.");
}
