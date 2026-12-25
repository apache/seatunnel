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

package org.apache.seatunnel.connectors.seatunnel.openai;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;

import lombok.Getter;

import java.io.Serializable;

/** Strongly-typed view of the source options with cross-option validation. */
@Getter
class OpenAIConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String apiKey;
    private final OpenAIResource resource;
    private final String purpose;
    private final int pageSize;
    private final String order;
    private final int maxRecords;
    private final int timeout;
    private final int retries;
    private final String baseUrl;
    private final CatalogTable table;

    OpenAIConfig(ReadonlyConfig config) {
        this.apiKey = config.get(OpenAISourceOptions.API_KEY);
        if (apiKey == null || apiKey.trim().isEmpty()) {
            throw new IllegalArgumentException("api_key is required for the OpenAI source");
        }
        String resourceName = config.get(OpenAISourceOptions.RESOURCE);
        if (resourceName == null) {
            throw new IllegalArgumentException(
                    "resource is required: one of "
                            + String.join(", ", OpenAISourceOptions.RESOURCE_NAMES));
        }
        this.resource = OpenAIResource.of(resourceName);
        this.purpose = config.get(OpenAISourceOptions.PURPOSE);
        if (purpose != null && resource != OpenAIResource.FILES) {
            throw new IllegalArgumentException(
                    "purpose is only accepted for resource = files, not " + resource.getName());
        }
        Integer pageSizeValue = config.get(OpenAISourceOptions.PAGE_SIZE);
        this.pageSize = clamp(pageSizeValue == null ? 100 : pageSizeValue, 1, 100);
        String orderValue = config.get(OpenAISourceOptions.ORDER);
        if (orderValue == null || !OpenAISourceOptions.ORDERS.contains(orderValue)) {
            throw new IllegalArgumentException(
                    "order must be one of "
                            + String.join(", ", OpenAISourceOptions.ORDERS)
                            + ", got: "
                            + orderValue);
        }
        this.order = orderValue;
        this.maxRecords =
                config.getOptional(OpenAISourceOptions.MAX_RECORDS).isPresent()
                        ? range(
                                config.get(OpenAISourceOptions.MAX_RECORDS),
                                1,
                                Integer.MAX_VALUE,
                                "max_records")
                        : Integer.MAX_VALUE;
        Integer timeoutValue = config.get(OpenAISourceOptions.TIMEOUT);
        this.timeout = clamp(timeoutValue == null ? 10000 : timeoutValue, 100, 120000);
        Integer retriesValue = config.get(OpenAISourceOptions.RETRIES);
        this.retries = clamp(retriesValue == null ? 3 : retriesValue, 0, 10);
        this.baseUrl = trimTrailingSlash(config.get(OpenAISourceOptions.BASE_URL));
        boolean insecureAllowed =
                Boolean.TRUE.equals(config.get(OpenAISourceOptions.ALLOW_INSECURE_URL));
        validateBaseUrl(baseUrl, insecureAllowed);
        this.table = resource.fixedCatalogTable();
    }

    /**
     * The Bearer credential is sent to this URL unconditionally, so the endpoint must be a strict
     * HTTPS origin: the scheme is forced, and query, fragment and userinfo components are rejected.
     * A plaintext endpoint is only reachable through the explicit test-scoped {@code
     * allow_insecure_url} switch, which defaults to false so production configs cannot ship the key
     * over an unencrypted connection.
     */
    private static void validateBaseUrl(String url, boolean insecureAllowed) {
        if (url == null || url.isEmpty()) {
            throw new IllegalArgumentException("base_url must not be empty");
        }
        java.net.URI uri;
        try {
            uri = java.net.URI.create(url);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("base_url is not a valid URL: " + url, e);
        }
        if (!"https".equals(uri.getScheme()) && !insecureAllowed) {
            throw new IllegalArgumentException(
                    "base_url must be an https endpoint so the api_key is never sent in"
                            + " plaintext; use the allow_insecure_url switch only for tests");
        }
        if (uri.getRawQuery() != null
                || uri.getRawFragment() != null
                || uri.getRawUserInfo() != null) {
            throw new IllegalArgumentException(
                    "base_url must be a bare origin such as https://api.openai.com/v1");
        }
        if (uri.getHost() == null
                || uri.getHost().isEmpty()
                        && !(uri.getScheme() != null
                                && uri.getSchemeSpecificPart() != null
                                && uri.getSchemeSpecificPart().startsWith("//"))) {
            // Bare host forms like "api.openai.com" (no scheme) are rejected - https is explicit.
            throw new IllegalArgumentException(
                    "base_url must include a scheme and host such as https://api.openai.com/v1");
        }
    }

    private static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }

    private static int range(int value, int min, int max, String name) {
        if (value < min || value > max) {
            throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
        }
        return value;
    }

    private static String trimTrailingSlash(String url) {
        if (url == null) {
            return null;
        }
        String trimmed = url.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }
}
