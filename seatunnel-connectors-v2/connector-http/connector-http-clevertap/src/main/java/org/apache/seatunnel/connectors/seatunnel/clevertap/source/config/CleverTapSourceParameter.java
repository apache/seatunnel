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

package org.apache.seatunnel.connectors.seatunnel.clevertap.source.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpCommonOptions;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpRequestMethod;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpSourceOptions;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Pattern;

public class CleverTapSourceParameter extends HttpParameter {

    public static final int MAX_BATCH_SIZE = 5000;
    public static final String ACCOUNT_ID_HEADER = "X-CleverTap-Account-Id";
    public static final String PASSCODE_HEADER = "X-CleverTap-Passcode";

    private static final String DEFAULT_HOST = "https://api.clevertap.com";
    private static final Pattern REGION_PATTERN = Pattern.compile("[a-z0-9]+");
    private static final DateTimeFormatter DATE_FORMAT =
            DateTimeFormatter.ofPattern("uuuuMMdd").withResolverStyle(ResolverStyle.STRICT);

    private int pageSize;

    public int getPageSize() {
        return pageSize;
    }

    @Override
    public void buildWithConfig(ReadonlyConfig pluginConfig) {
        String accountId =
                requireNonBlank(pluginConfig.get(CleverTapSourceOptions.ACCOUNT_ID), "account_id");
        String passcode =
                requireNonBlank(pluginConfig.get(CleverTapSourceOptions.PASSCODE), "passcode");
        String eventName =
                requireNonBlank(pluginConfig.get(CleverTapSourceOptions.EVENT_NAME), "event_name");
        int from = validateDate(pluginConfig.get(CleverTapSourceOptions.FROM_DATE), "from_date");
        int to = validateDate(pluginConfig.get(CleverTapSourceOptions.TO_DATE), "to_date");
        if (from > to) {
            throw new IllegalArgumentException(
                    "CleverTap option 'from_date' must not be after 'to_date'");
        }
        pageSize = pluginConfig.get(CleverTapSourceOptions.BATCH_SIZE);
        if (pageSize < 1 || pageSize > MAX_BATCH_SIZE) {
            throw new IllegalArgumentException(
                    "CleverTap option 'batch_size' must be between 1 and " + MAX_BATCH_SIZE);
        }

        setUrl(resolveHost(pluginConfig) + "/1/events.json");
        setMethod(HttpRequestMethod.POST);
        setParams(Collections.emptyMap());
        setKeepParamsAsForm(false);

        Map<String, String> headers =
                new LinkedHashMap<>(
                        pluginConfig
                                .getOptional(HttpCommonOptions.HEADERS)
                                .orElse(Collections.emptyMap()));
        setHeader(headers, ACCOUNT_ID_HEADER, accountId);
        setHeader(headers, PASSCODE_HEADER, passcode);
        setHeader(headers, "Content-Type", "application/json");
        setHeaders(headers);
        validateCredentialScheme(ACCOUNT_ID_HEADER, PASSCODE_HEADER);

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("event_name", eventName);
        body.put("from", from);
        body.put("to", to);
        setBody(JsonUtils.toJsonString(body));

        setRetry(pluginConfig.getOptional(HttpCommonOptions.RETRY).orElse(0));
        setRetryBackoffMultiplierMillis(
                pluginConfig.get(HttpCommonOptions.RETRY_BACKOFF_MULTIPLIER_MS));
        setRetryBackoffMaxMillis(pluginConfig.get(HttpCommonOptions.RETRY_BACKOFF_MAX_MS));
        setConnectTimeoutMs(pluginConfig.get(HttpSourceOptions.CONNECT_TIMEOUT_MS));
        setSocketTimeoutMs(pluginConfig.get(HttpSourceOptions.SOCKET_TIMEOUT_MS));
    }

    private static String resolveHost(ReadonlyConfig pluginConfig) {
        String baseUrl = pluginConfig.getOptional(CleverTapSourceOptions.BASE_URL).orElse(null);
        if (baseUrl != null && !baseUrl.trim().isEmpty()) {
            String normalized = baseUrl.trim();
            while (normalized.endsWith("/")) {
                normalized = normalized.substring(0, normalized.length() - 1);
            }
            return normalized;
        }
        String region = pluginConfig.getOptional(CleverTapSourceOptions.REGION).orElse(null);
        if (region == null || region.trim().isEmpty()) {
            return DEFAULT_HOST;
        }
        String key = region.trim().toLowerCase();
        if (!REGION_PATTERN.matcher(key).matches()) {
            throw new IllegalArgumentException(
                    "CleverTap option 'region' must be a region key such as in1, sg1 or us1");
        }
        return "https://" + key + ".api.clevertap.com";
    }

    private static int validateDate(Integer value, String optionName) {
        try {
            LocalDate.parse(String.valueOf(value), DATE_FORMAT);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "CleverTap option '" + optionName + "' must be a valid YYYYMMDD date", e);
        }
        return value;
    }

    private static void setHeader(Map<String, String> headers, String name, String value) {
        headers.keySet().removeIf(headerName -> headerName.equalsIgnoreCase(name));
        headers.put(name, value);
    }

    private static String requireNonBlank(String value, String optionName) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(
                    "CleverTap option '" + optionName + "' must not be blank");
        }
        return value.trim();
    }
}
