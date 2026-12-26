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

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

/** Options shared by the Customer.io App and Track APIs. */
final class CustomerIOOptions {
    static final String NAME = "CustomerIO";

    static final Option<String> REGION =
            Options.key("region")
                    .stringType()
                    .defaultValue("US")
                    .withDescription("Customer.io workspace region: US or EU.");

    static final Option<Integer> CONNECT_TIMEOUT =
            integer("connect_timeout_ms", 10000, "TCP connection timeout in milliseconds.");

    static final Option<Integer> READ_TIMEOUT =
            integer("read_timeout_ms", 30000, "Socket read timeout in milliseconds.");

    static final Option<Integer> DEADLINE =
            integer("request_deadline_ms", 120000, "Deadline for one request including retries.");

    static final Option<Integer> MAX_BYTES =
            integer(
                    "max_response_bytes",
                    8388608,
                    "Independent wire and decoded response byte limits.");

    static final Option<String> TRUST =
            text(
                    "tls_trust_certificate",
                    "Worker-local absolute path to a PEM or DER trust anchor.");

    private CustomerIOOptions() {}

    static Option<String> text(String key, String description) {
        return Options.key(key).stringType().noDefaultValue().withDescription(description);
    }

    static Option<Integer> integer(String key, int defaultValue, String description) {
        return Options.key(key).intType().defaultValue(defaultValue).withDescription(description);
    }
}
