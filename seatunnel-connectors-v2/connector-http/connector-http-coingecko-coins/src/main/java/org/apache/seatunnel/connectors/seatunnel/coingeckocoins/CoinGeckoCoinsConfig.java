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

package org.apache.seatunnel.connectors.seatunnel.coingeckocoins;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.ResolverStyle;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.ACCESS_KEY;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.API_PLAN;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.COIN_ID;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.CONNECT_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.DAYS;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.MAX_ATTEMPTS;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.MAX_HISTORY_DAYS;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.MAX_RESPONSE_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.READ_TIMEOUT_MS;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.REQUEST_DEADLINE_MS;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.RESOURCE;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.TLS_TRUST_CERTIFICATE;
import static org.apache.seatunnel.connectors.seatunnel.coingeckocoins.CoinGeckoCoinsSourceOptions.VS_CURRENCY;

/**
 * Validates one CoinGecko resource and binds it to its plan and query scope.
 *
 * <p>Credentials go only to the selected plan's authority and are excluded from split fields.
 */
final class CoinGeckoCoinsConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final int FREE_HISTORY_DAYS = 365;
    private static final Pattern COIN = Pattern.compile("[A-Za-z0-9._~-]{1,256}");
    private static final Pattern CURRENCY = Pattern.compile("[A-Za-z0-9_-]{1,32}");
    private static final Pattern DAY_NUMBER = Pattern.compile("[0-9]{1,10}");
    private static final Pattern ISO_DATE = Pattern.compile("[0-9]{4}-[0-9]{2}-[0-9]{2}");
    private static final Pattern LEGACY_DATE = Pattern.compile("[0-9]{2}-[0-9]{2}-[0-9]{4}");
    private static final DateTimeFormatter DMY =
            DateTimeFormatter.ofPattern("dd-MM-uuuu", Locale.ROOT)
                    .withResolverStyle(ResolverStyle.STRICT);

    final Resource resource;
    final Plan plan;
    final String host;
    final String coinId;
    final String accessKey;
    final String currency;
    final String days;
    final LocalDate start;
    final LocalDate end;
    final String scope;
    final int maxHistoryDays;
    final int connectTimeout;
    final int readTimeout;
    final int deadlineMs;
    final int maxAttempts;
    final int maxBytes;
    final String trustCertificate;

    CoinGeckoCoinsConfig(ReadonlyConfig options) {
        resource = Resource.of(options.get(RESOURCE));
        plan = Plan.of(options.get(API_PLAN));
        host = plan.host;
        accessKey = options.getOptional(ACCESS_KEY).orElse(null);
        validateKey(plan, accessKey);
        coinId = options.get(COIN_ID);
        if (coinId == null
                || !COIN.matcher(coinId).matches()
                || coinId.equals(".")
                || coinId.equals("..")) {
            throw invalid("coin_id must be one valid CoinGecko path ID");
        }
        maxHistoryDays = number(options, MAX_HISTORY_DAYS, 1, 100000);
        if (resource == Resource.MARKET_CHART) {
            currency = currency(options.getOptional(VS_CURRENCY).orElse(null));
            days = days(options.get(DAYS), plan);
            start = null;
            end = null;
        } else {
            start = date(options, START_DATE);
            end = date(options, END_DATE);
            if (start == null) {
                throw invalid("start_date is required for history");
            }
            if (end != null && (end.isBefore(start) || historyDays(start, end) > maxHistoryDays)) {
                throw invalid("end_date precedes start_date or exceeds max_history_days");
            }
            currency = null;
            days = null;
        }
        connectTimeout = number(options, CONNECT_TIMEOUT_MS, 1, 120000);
        readTimeout = number(options, READ_TIMEOUT_MS, 1, 300000);
        deadlineMs = number(options, REQUEST_DEADLINE_MS, 1, 300000);
        maxAttempts = number(options, MAX_ATTEMPTS, 1, 10);
        maxBytes = number(options, MAX_RESPONSE_BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate =
                options.getOptional(TLS_TRUST_CERTIFICATE)
                        .map(CoinGeckoCoinsConfig::certificate)
                        .orElse(null);
        scope =
                CoinGeckoCoinsJson.fingerprint(
                        List.of(
                                plan.id,
                                host,
                                resource.id,
                                coinId,
                                text(accessKey),
                                text(currency),
                                text(days),
                                text(start),
                                text(end),
                                Integer.toString(maxHistoryDays)));
    }

    String target(LocalDate date) {
        String route = "/api/v3/coins/" + coinId + "/" + resource.id;
        if (resource == Resource.MARKET_CHART) {
            return route + "?vs_currency=" + currency + "&days=" + days;
        }
        return route + "?date=" + (plan == Plan.DEMO ? DMY.format(date) : date.toString());
    }

    static long historyDays(LocalDate start, LocalDate end) {
        return ChronoUnit.DAYS.between(start, end) + 1;
    }

    private static void validateKey(Plan plan, String key) {
        if (plan == Plan.PUBLIC) {
            if (key != null) {
                throw invalid("access_key requires api_plan demo or pro");
            }
            return;
        }
        if (key == null
                || key.isEmpty()
                || key.length() > 4096
                || !key.chars().allMatch(ch -> ch >= 33 && ch <= 126)) {
            throw invalid(
                    "access_key is required for demo and pro and must be a visible ASCII key");
        }
    }

    private static String currency(String value) {
        if (value == null || !CURRENCY.matcher(value).matches()) {
            throw invalid(
                    "vs_currency is required for market_chart and must be a valid quote code");
        }
        return value.toLowerCase(Locale.ROOT);
    }

    private static String days(String value, Plan plan) {
        if ("max".equals(value)) {
            // The public API rejects an unbounded request even though it allows its full 365 days.
            return plan == Plan.PRO ? value : Integer.toString(FREE_HISTORY_DAYS);
        }
        if (value != null && DAY_NUMBER.matcher(value).matches()) {
            try {
                int count = Integer.parseInt(value);
                if (count > 0 && (plan == Plan.PRO || count <= FREE_HISTORY_DAYS)) {
                    return Integer.toString(count);
                }
            } catch (NumberFormatException ignored) {
                // Expose the option's limits without echoing a substituted value.
            }
        }
        throw invalid("days must be a positive integer or max; public and demo allow up to 365");
    }

    private static LocalDate date(ReadonlyConfig options, Option<String> option) {
        String value = options.getOptional(option).orElse(null);
        if (value == null) {
            return null;
        }
        try {
            LocalDate date = null;
            if (ISO_DATE.matcher(value).matches()) {
                date = LocalDate.parse(value);
            } else if (LEGACY_DATE.matcher(value).matches()) {
                date = LocalDate.parse(value, DMY);
            }
            if (date != null && date.getYear() > 0) {
                return date;
            }
        } catch (DateTimeException ignored) {
            // Values can come from configuration substitution; report the option name only.
        }
        throw invalid(option.key() + " must be a calendar date in YYYY-MM-DD or DD-MM-YYYY format");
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
        int value = options.get(option);
        if (value < min || value > max) {
            throw invalid(option.key() + " is outside the permitted range");
        }
        return value;
    }

    private static String text(Object value) {
        return value == null ? "" : value.toString();
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException("CoinGecko Coins source: " + reason);
    }

    /**
     * Selects a single API collection with an independent request schedule.
     *
     * <p>Charts have one provider response while history has one response per UTC date.
     */
    enum Resource {
        MARKET_CHART("market_chart"),
        HISTORY("history");

        final String id;

        Resource(String id) {
            this.id = id;
        }

        static Resource of(String name) {
            for (Resource value : values()) {
                if (value.id.equals(name)) {
                    return value;
                }
            }
            throw invalid("resource must be market_chart or history");
        }
    }

    /**
     * Pairs the selected API authority with its matching credential header.
     *
     * <p>Public requests have no credential or authentication query.
     */
    enum Plan {
        PUBLIC("public", "api.coingecko.com", null),
        DEMO("demo", "api.coingecko.com", "x-cg-demo-api-key"),
        PRO("pro", "pro-api.coingecko.com", "x-cg-pro-api-key");

        final String id;
        final String host;
        final String keyHeader;

        Plan(String id, String host, String keyHeader) {
            this.id = id;
            this.host = host;
            this.keyHeader = keyHeader;
        }

        static Plan of(String name) {
            for (Plan value : values()) {
                if (value.id.equals(name)) {
                    return value;
                }
            }
            throw invalid("api_plan must be public, demo or pro");
        }
    }
}
