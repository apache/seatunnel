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
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.Base64;

/**
 * Validates fixed regional origins and the network budget on the driver.
 *
 * <p>The region and request direction select the host before credentials are sent.
 */
final class CustomerIOTransport implements Serializable {
    private static final long serialVersionUID = 1L;
    final String host;
    final String authorization;
    final String trustCertificate;
    final int maxAttempts;
    final int deadlineMs;
    final int connectTimeout;
    final int readTimeout;
    final int maxBytes;

    private CustomerIOTransport(ReadonlyConfig options, boolean source) {
        String region = options.get(CustomerIOSourceOptions.REGION);
        if (!"US".equals(region) && !"EU".equals(region)) {
            throw invalid("region must be US or EU");
        }
        host = (source ? "api" : "track") + ("EU".equals(region) ? "-eu" : "") + ".customer.io";
        if (source) {
            authorization = "Bearer " + credential(options, CustomerIOSourceOptions.TOKEN);
        } else {
            String username = credential(options, CustomerIOSourceOptions.USERNAME);
            if (username.contains(":")) {
                throw invalid("username must not contain a colon");
            }
            String value = username + ":" + credential(options, CustomerIOSourceOptions.PASSWORD);
            authorization =
                    "Basic "
                            + Base64.getEncoder()
                                    .encodeToString(value.getBytes(StandardCharsets.US_ASCII));
        }
        maxAttempts = source ? integer(options, CustomerIOSourceOptions.ATTEMPTS, 1, 10) : 1;
        deadlineMs = integer(options, CustomerIOSourceOptions.DEADLINE, 1, 600000);
        connectTimeout = integer(options, CustomerIOSourceOptions.CONNECT_TIMEOUT, 1, 120000);
        readTimeout = integer(options, CustomerIOSourceOptions.READ_TIMEOUT, 1, 120000);
        maxBytes = integer(options, CustomerIOSourceOptions.MAX_BYTES, 1024, 33554432);
        trustCertificate = options.getOptional(CustomerIOSourceOptions.TRUST).orElse(null);
        try {
            if (trustCertificate != null && !Path.of(trustCertificate).isAbsolute()) {
                throw invalid("tls_trust_certificate must be an absolute worker path");
            }
        } catch (InvalidPathException ignored) {
            throw invalid("tls_trust_certificate must be an absolute worker path");
        }
    }

    static CustomerIOTransport app(ReadonlyConfig options) {
        return new CustomerIOTransport(options, true);
    }

    static CustomerIOTransport track(ReadonlyConfig options) {
        return new CustomerIOTransport(options, false);
    }

    static int integer(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        int value = options.get(option);
        if (value < min || value > max) {
            throw invalid(option.key() + " is outside its supported range");
        }
        return value;
    }

    static IllegalArgumentException invalid(String message) {
        return new IllegalArgumentException("Customer.io " + message);
    }

    private static String credential(ReadonlyConfig options, Option<String> option) {
        String value = options.getOptional(option).orElse("");
        if (value.length() > 4096 || !value.matches("[\\x21-\\x7e]+")) {
            throw invalid(
                    option.key() + " must be a nonempty printable ASCII credential without spaces");
        }
        return value;
    }
}
