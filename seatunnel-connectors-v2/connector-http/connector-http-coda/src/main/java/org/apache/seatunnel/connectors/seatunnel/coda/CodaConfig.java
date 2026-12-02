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

package org.apache.seatunnel.connectors.seatunnel.coda;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.MAX_PAGES;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.PAGE_SIZE;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.ROW_VALUE_FORMAT;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.coda.CodaSourceOptions.TOKEN;

/**
 * Binds the Coda reader to its fixed API authority, selected collection and read limits.
 *
 * <p>A changed token or result-affecting option changes checkpoint scope.
 */
final class CodaConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern BEARER = Pattern.compile("[A-Za-z0-9._~+/=-]{1,4096}");
    private static final Set<String> VALUE_FORMATS = Set.of("simple", "simpleWithArrays", "rich");
    final String host = "coda.io";
    final String token;
    final CodaResource resource;
    final String scope;
    final int pageSize;
    final String rowValueFormat;
    final int maxPages;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;

    CodaConfig(ReadonlyConfig options) {
        token = options.get(TOKEN);
        if (token == null || !BEARER.matcher(token).matches()) {
            throw invalid("token must be a valid HTTP Bearer token");
        }
        resource = CodaResource.of(options.get(RESOURCE));
        pageSize =
                options.getOptional(PAGE_SIZE)
                        .map(size -> checked(PAGE_SIZE, size, 1, 1000))
                        .orElse(0);
        rowValueFormat = options.getOptional(ROW_VALUE_FORMAT).orElse(null);
        if (rowValueFormat != null
                && (resource != CodaResource.ROWS || !VALUE_FORMATS.contains(rowValueFormat))) {
            throw invalid("row_value_format must select simple, simpleWithArrays or rich on rows");
        }
        maxPages = number(options, MAX_PAGES, 1, 100000);
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(CodaConfig::certificate)
                        .orElse(null);
        scope =
                CodaJson.fingerprint(
                        List.of(
                                host,
                                resource.id,
                                token,
                                Integer.toString(pageSize),
                                rowValueFormat == null ? "" : rowValueFormat,
                                Integer.toString(maxPages)));
    }

    private static String certificate(String value) {
        try {
            if (Path.of(value).isAbsolute()) {
                return value;
            }
        } catch (InvalidPathException ignored) {
            // A configured filesystem path can contain sensitive names.
        }
        throw invalid("tls_trust_certificate must be an absolute path");
    }

    private static int number(ReadonlyConfig options, Option<Integer> option, int min, int max) {
        return checked(option, options.get(option), min, max);
    }

    private static int checked(Option<Integer> option, int value, int min, int max) {
        if (value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("Coda source: " + reason);
    }
}
