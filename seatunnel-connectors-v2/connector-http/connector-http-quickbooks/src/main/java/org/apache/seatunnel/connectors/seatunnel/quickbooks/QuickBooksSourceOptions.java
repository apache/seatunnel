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

package org.apache.seatunnel.connectors.seatunnel.quickbooks;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;

import java.io.Serializable;
import java.net.URI;

final class QuickBooksSourceOptions implements Serializable {
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "QuickBooks Online OAuth 2.0 access token without the Bearer prefix.");
    static final Option<String> REALM_ID =
            Options.key("realm_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("QuickBooks Online company ID.");
    static final Option<String> BASE_URL =
            Options.key("base_url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("QuickBooks Online sandbox or production API origin.");
    static final Option<Boolean> ALLOW_INSECURE_HTTP =
            Options.key("allow_insecure_http")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription(
                            "Allow HTTP for local mock servers only. Use dummy credentials.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Invoices per request, from 1 to 1000.");
    static final Option<Integer> RETRY =
            Options.key("retry")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Retries per page for HTTP 429 and 5xx, from 0 to 10.");

    final String token;
    final URI endpoint;
    final int pageSize;
    final int retry;

    QuickBooksSourceOptions(ReadonlyConfig config) {
        ConfigValidator.of(config).validate(new QuickBooksSourceFactory().optionRule());
        token = config.get(TOKEN);
        if (!token.matches("[!-~]+")) {
            throw new IllegalArgumentException("Invalid QuickBooks token");
        }
        String realm = config.get(REALM_ID);
        if (!realm.matches("[0-9]+")) {
            throw new IllegalArgumentException("QuickBooks realm_id must be numeric");
        }
        String base = config.get(BASE_URL);
        // Restrict cleartext test endpoints to local fixtures.
        boolean fixture =
                config.get(ALLOW_INSECURE_HTTP)
                        && base.matches(
                                "http://(localhost|127[.]0[.]0[.]1|host[.]testcontainers[.]internal):[0-9]+");
        if (!fixture
                && !"https://quickbooks.api.intuit.com".equals(base)
                && !"https://sandbox-quickbooks.api.intuit.com".equals(base)) {
            throw new IllegalArgumentException("Invalid QuickBooks base_url");
        }
        endpoint = URI.create(base + "/v3/company/" + realm + "/query");
        pageSize = config.get(PAGE_SIZE);
        retry = config.get(RETRY);
        if (pageSize < 1 || pageSize > 1000) {
            throw new IllegalArgumentException("QuickBooks page_size must be between 1 and 1000");
        }
        if (retry < 0 || retry > 10) {
            throw new IllegalArgumentException("QuickBooks retry must be between 0 and 10");
        }
    }
}
