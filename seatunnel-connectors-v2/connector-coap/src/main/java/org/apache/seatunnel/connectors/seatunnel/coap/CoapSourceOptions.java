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

package org.apache.seatunnel.connectors.seatunnel.coap;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;

/** Defines the CoAP source factory configuration contract using the shared options. */
final class CoapSourceOptions {
    static final Option<String> BIND_HOST =
            Options.key("bind_host")
                    .stringType()
                    .defaultValue("0.0.0.0")
                    .withDescription("Numeric address of the UDP listener.");
    static final Option<Integer> PORT =
            Options.key("port").intType().defaultValue(5683).withDescription("UDP listener port.");
    static final Option<String> RESOURCE =
            Options.key("resource_path")
                    .stringType()
                    .defaultValue("/sdc")
                    .withDescription("Absolute path of the CoAP listener resource.");
    static final Option<Integer> QUEUE =
            Options.key("queue_capacity")
                    .intType()
                    .defaultValue(128)
                    .withDescription(
                            "Maximum complete inbound messages waiting for the source reader.");
    static final Option<Integer> PEERS =
            Options.key("max_peers")
                    .intType()
                    .defaultValue(64)
                    .withDescription("Maximum simultaneously tracked source peer addresses.");
    static final Option<Integer> CONCURRENCY =
            Options.key("max_concurrent_requests")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum source protocol workers.");
    static final Option<Long> LIMIT =
            Options.key("stop_after_messages")
                    .longType()
                    .defaultValue(0L)
                    .withDescription(
                            "Stop after this many accepted messages, or zero for continuous collection.");

    private CoapSourceOptions() {}

    /** Returns the direction-specific required and optional configuration options. */
    static OptionRule optionRule() {
        return OptionRule.builder()
                .optional(
                        CoapSourceOptions.BIND_HOST,
                        CoapSourceOptions.PORT,
                        CoapSourceOptions.RESOURCE,
                        CoapOptions.FORMAT,
                        CoapOptions.BODY_SIZE,
                        CoapSourceOptions.QUEUE,
                        CoapSourceOptions.PEERS,
                        CoapSourceOptions.CONCURRENCY,
                        CoapOptions.BLOCK_TIMEOUT,
                        CoapSourceOptions.LIMIT,
                        CoapOptions.CSV_DELIMITER,
                        CoapOptions.AVRO_SCHEMA,
                        CoapOptions.PROTOBUF_SCHEMA,
                        CoapOptions.PROTOBUF_MESSAGE,
                        CoapOptions.XML_PATH,
                        CoapOptions.XML_NAMESPACES,
                        CoapOptions.XML_PRESERVE_ROOT,
                        CoapOptions.RECORD_HEADER_FIELD,
                        CoapOptions.LOG_MODE,
                        CoapOptions.LOG_PATTERN,
                        CoapOptions.LOG_GROUPS,
                        CoapOptions.GROK_DEFINITIONS,
                        CoapOptions.DATAGRAM_MODE,
                        CoapOptions.DATAGRAM_SEPARATOR,
                        CoapOptions.NETFLOW_TEMPLATES,
                        CoapOptions.NETFLOW_TEMPLATE_TIMEOUT,
                        CoapOptions.COLLECTD_USER,
                        CoapOptions.COLLECTD_PASSWORD,
                        CoapOptions.COLLECTD_TYPES,
                        CoapOptions.COLLECTD_CONVERT_TIME,
                        CoapOptions.COLLECTD_OMIT_INTERVAL,
                        ConnectorCommonOptions.SCHEMA)
                .build();
    }
}
