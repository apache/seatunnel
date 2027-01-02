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

package org.apache.seatunnel.connectors.seatunnel.slack.source;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.api.options.MultiTableCommonOptions;
import org.apache.seatunnel.api.options.MultiTableFailurePolicy;
import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.slack.config.SlackSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.slack.exception.SlackConnectorException;

import java.io.Serializable;
import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

final class SlackSourceConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    enum Resource {
        CONVERSATIONS("conversations", "conversations.list"),
        USERS("users", "users.list");

        final String optionValue;
        final String apiMethod;

        Resource(String optionValue, String apiMethod) {
            this.optionValue = optionValue;
            this.apiMethod = apiMethod;
        }

        static Resource from(String value) {
            if (value != null) {
                for (Resource resource : values()) {
                    if (resource.optionValue.equals(value)) {
                        return resource;
                    }
                }
            }
            throw failure("resource must be 'conversations' or 'users'");
        }
    }

    private static final Set<String> VALID_CONVERSATION_TYPES =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList("public_channel", "private_channel", "mpim", "im")));

    final String token;
    final Resource resource;
    final String types;
    final boolean excludeArchived;
    final boolean includeRawJson;
    final String endpoint;
    final int pageSize;
    final int maxPages;
    final int retries;
    final int retryDelay;
    final int timeout;
    final int maxBytes;

    @SuppressWarnings("unchecked")
    static void validateOptions(ReadonlyConfig options, OptionRule rule) {
        if (get(options, MultiTableCommonOptions.MULTI_TABLE_FAILURE_POLICY)
                != MultiTableFailurePolicy.FAIL_FAST) {
            throw failure("Slack source supports only multi_table.failure_policy=FAIL_FAST");
        }
        Map<String, Object> validation = new HashMap<>(options.getSourceMap());
        validation.remove(MultiTableCommonOptions.MULTI_TABLE_FAILURE_POLICY.key());
        if (validation.get("multi_table") instanceof Map) {
            Map<String, Object> nested =
                    new HashMap<>((Map<String, Object>) validation.get("multi_table"));
            nested.remove("failure_policy");
            if (nested.isEmpty()) {
                validation.remove("multi_table");
            } else {
                validation.put("multi_table", nested);
            }
        }
        ConfigValidator.validateUnknownKeys(ReadonlyConfig.fromMap(validation), rule, "Slack");
        if (options.getSourceMap().containsKey("schema")) {
            throw failure("Slack source uses a fixed schema");
        }
        if (get(options, EnvCommonOptions.PARALLELISM) != 1) {
            throw failure("Slack source requires parallelism=1");
        }
    }

    SlackSourceConfig(ReadonlyConfig options) {
        validateOptions(options, SlackSourceFactory.discoveryRule());
        token = get(options, SlackSourceOptions.TOKEN);
        if (token == null || token.length() > 8192 || !token.matches("[A-Za-z0-9._~+/-]+=*")) {
            throw failure("Invalid token (value withheld)");
        }
        boolean mock = get(options, SlackSourceOptions.MOCK_MODE);
        if (mock && !token.equals("mock-token")) {
            throw failure("mock_mode requires token=mock-token");
        }
        resource = Resource.from(get(options, SlackSourceOptions.RESOURCE));
        types = validateTypes(get(options, SlackSourceOptions.TYPES));
        excludeArchived = Boolean.TRUE.equals(get(options, SlackSourceOptions.EXCLUDE_ARCHIVED));
        includeRawJson = Boolean.TRUE.equals(get(options, SlackSourceOptions.INCLUDE_RAW_JSON));
        String baseUrl = validateBaseUrl(get(options, SlackSourceOptions.API_BASE_URL), mock);
        endpoint = baseUrl + "/" + resource.apiMethod;
        pageSize = range(get(options, SlackSourceOptions.PAGE_SIZE), 1, 1000, "page_size");
        maxPages = range(get(options, SlackSourceOptions.MAX_PAGES), 1, 100000, "max_pages");
        retries = range(get(options, SlackSourceOptions.MAX_RETRIES), 0, 5, "max_retries");
        retryDelay =
                range(get(options, SlackSourceOptions.RETRY_DELAY_MS), 1, 60000, "retry_delay_ms");
        timeout =
                range(
                        get(options, SlackSourceOptions.REQUEST_TIMEOUT_MS),
                        1,
                        120000,
                        "request_timeout_ms");
        maxBytes =
                range(
                        get(options, SlackSourceOptions.MAX_RESPONSE_BYTES),
                        1024,
                        16777216,
                        "max_response_bytes");
    }

    private static <T> T get(ReadonlyConfig config, Option<T> option) {
        try {
            return config.get(option);
        } catch (RuntimeException e) {
            throw failure("Invalid option " + option.key() + " (value withheld)");
        }
    }

    private static String validateTypes(String value) {
        if (value == null || value.trim().isEmpty()) {
            throw failure("types must not be blank");
        }
        String normalized =
                Arrays.stream(value.split(","))
                        .map(String::trim)
                        .filter(s -> !s.isEmpty())
                        .collect(Collectors.joining(","));
        if (normalized.isEmpty()) {
            throw failure("types must not be blank");
        }
        for (String part : normalized.split(",")) {
            if (!VALID_CONVERSATION_TYPES.contains(part)) {
                throw failure(
                        "Invalid types entry '"
                                + part
                                + "'; allowed: public_channel, private_channel, mpim, im");
            }
        }
        return normalized;
    }

    private static String validateBaseUrl(String value, boolean mock) {
        try {
            URI uri = URI.create(value);
            if (uri.getHost() == null
                    || uri.getPort() == 0
                    || uri.getPort() > 65535
                    || uri.getRawUserInfo() != null
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null
                    || !("https".equals(uri.getScheme())
                            || (mock && "http".equals(uri.getScheme())))) {
                throw new IllegalArgumentException();
            }
            String path = uri.getRawPath();
            if (path != null && path.endsWith("/")) {
                path = path.substring(0, path.length() - 1);
            }
            if (path != null && !path.isEmpty() && !"/api".equals(path)) {
                throw new IllegalArgumentException();
            }
            StringBuilder clean = new StringBuilder();
            clean.append(uri.getScheme()).append("://").append(uri.getHost());
            if (uri.getPort() != -1) {
                clean.append(":").append(uri.getPort());
            }
            if (path != null && !path.isEmpty()) {
                clean.append(path);
            }
            return clean.toString();
        } catch (RuntimeException e) {
            throw failure(
                    "api_base_url must be an HTTPS Slack API base URL (e.g. https://slack.com/api) without user info, query or fragment");
        }
    }

    private static int range(int value, int min, int max, String name) {
        if (value < min || value > max) {
            throw failure(name + " must be between " + min + " and " + max);
        }
        return value;
    }

    static SlackConnectorException failure(String message) {
        return new SlackConnectorException(CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT, message);
    }
}
