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

import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.ZoneId;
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

    private static final int DEFAULT_POLL_INTERVAL_MS = 60_000;

    private int pageSize;
    private String eventName;
    private int fromDate;
    private Integer toDate;
    private ZoneId zone;
    private long lookbackSeconds;

    public int getPageSize() {
        return pageSize;
    }

    public String getEventName() {
        return eventName;
    }

    public int getFromDate() {
        return fromDate;
    }

    /** End date from the config, or null in streaming mode where it means "today". */
    public Integer getToDate() {
        return toDate;
    }

    public ZoneId getZone() {
        return zone;
    }

    public long getLookbackSeconds() {
        return lookbackSeconds;
    }

    /** JSON body of the cursor request for the given inclusive YYYYMMDD range. */
    public String requestBody(int from, int to) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("event_name", eventName);
        body.put("from", from);
        body.put("to", to);
        return JsonUtils.toJsonString(body);
    }

    @Override
    public void buildWithConfig(ReadonlyConfig pluginConfig) {
        String accountId =
                requireNonBlank(pluginConfig.get(CleverTapSourceOptions.ACCOUNT_ID), "account_id");
        String passcode =
                requireNonBlank(pluginConfig.get(CleverTapSourceOptions.PASSCODE), "passcode");
        eventName =
                requireNonBlank(pluginConfig.get(CleverTapSourceOptions.EVENT_NAME), "event_name");
        fromDate = validateDate(pluginConfig.get(CleverTapSourceOptions.FROM_DATE), "from_date");
        toDate =
                pluginConfig
                        .getOptional(CleverTapSourceOptions.TO_DATE)
                        .map(value -> validateDate(value, "to_date"))
                        .orElse(null);
        if (toDate != null && fromDate > toDate) {
            throw new IllegalArgumentException(
                    "CleverTap option 'from_date' must not be after 'to_date'");
        }
        zone = parseZone(pluginConfig.get(CleverTapSourceOptions.TIMEZONE));
        lookbackSeconds = pluginConfig.get(CleverTapSourceOptions.LOOKBACK_SECONDS);
        if (lookbackSeconds < 0) {
            throw new IllegalArgumentException(
                    "CleverTap option 'lookback_seconds' must not be negative");
        }
        int pollInterval =
                pluginConfig
                        .getOptional(HttpSourceOptions.POLL_INTERVAL_MILLS)
                        .orElse(DEFAULT_POLL_INTERVAL_MS);
        if (pollInterval < 0) {
            throw new IllegalArgumentException(
                    "CleverTap option 'poll_interval_millis' must not be negative");
        }
        setPollIntervalMillis(pollInterval);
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

        if (toDate != null) {
            setBody(requestBody(fromDate, toDate));
        }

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

    private static ZoneId parseZone(String timezone) {
        try {
            return ZoneId.of(requireNonBlank(timezone, "timezone"));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException(
                    "CleverTap option 'timezone' must be a valid time zone ID such as UTC or"
                            + " Asia/Kolkata",
                    e);
        }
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
