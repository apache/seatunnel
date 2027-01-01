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

/** Defines the CoAP sink factory configuration contract using the shared options. */
final class CoapSinkOptions {
    static final Option<String> URI =
            Options.key("url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Absolute unicast coap URI of the receiver.");
    static final Option<CoapOptions.Method> METHOD =
            Options.key("method")
                    .enumType(CoapOptions.Method.class)
                    .defaultValue(CoapOptions.Method.POST)
                    .withDescription("Method used for each input row.");
    static final Option<CoapOptions.RequestType> REQUEST_TYPE =
            Options.key("request_type")
                    .enumType(CoapOptions.RequestType.class)
                    .defaultValue(CoapOptions.RequestType.NON)
                    .withDescription("Confirmable CON or non-confirmable NON request.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(5000)
                    .withDescription("Maximum time to wait for a response for one row.");
    static final Option<String> PAYLOAD_FIELD =
            Options.key("payload_field")
                    .stringType()
                    .defaultValue("payload")
                    .withDescription("Input STRING or BYTES field for text or binary payloads.");
    static final Option<Boolean> AVRO_CONTAINER =
            Options.key("avro_container")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Write one Avro object container per row.");

    private CoapSinkOptions() {}

    /** Returns the direction-specific required and optional configuration options. */
    static OptionRule optionRule() {
        return OptionRule.builder()
                .required(CoapSinkOptions.URI)
                .optional(
                        CoapOptions.FORMAT,
                        CoapSinkOptions.METHOD,
                        CoapSinkOptions.REQUEST_TYPE,
                        CoapSinkOptions.TIMEOUT,
                        CoapOptions.BODY_SIZE,
                        CoapOptions.BLOCK_TIMEOUT,
                        CoapSinkOptions.PAYLOAD_FIELD,
                        CoapOptions.CSV_DELIMITER,
                        CoapOptions.PROTOBUF_SCHEMA,
                        CoapOptions.PROTOBUF_MESSAGE,
                        CoapSinkOptions.AVRO_CONTAINER)
                .build();
    }
}
