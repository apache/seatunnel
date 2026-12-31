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

package org.apache.seatunnel.connectors.seatunnel.google.searchconsole;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.CatalogTableUtil;
import org.apache.seatunnel.api.table.type.BasicType;

import lombok.Getter;

import java.io.Serializable;
import java.net.URI;
import java.net.URLEncoder;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.BACKOFF;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.DATA_STATE;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.DATA_STATES;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.DIMENSIONS;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.DIMENSION_NAMES;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.EMULATOR_URL;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.END_DATE;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.KEY_FILE;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.MAX_BYTES;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.MAX_ROWS;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.REPORT_TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.RETRIES;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.ROW_LIMIT;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.SEARCH_TYPE;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.SEARCH_TYPES;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.SITE;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.START_DATE;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.TIMEOUT;
import static org.apache.seatunnel.connectors.seatunnel.google.searchconsole.GoogleSearchConsoleSourceOptions.WINDOW_DAYS;

@Getter
final class GoogleSearchConsoleConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String site;
    private final String sitePath;
    private final String startDate;
    private final String endDate;
    private final List<String> dimensions;
    private final String searchType;
    private final String dataState;
    private final int windowDays;
    private final boolean dayWindows;
    private final String keyFile;
    private final String endpoint;
    private final int rowLimit;
    private final int maxRows;
    private final int maxBytes;
    private final int timeout;
    private final int reportTimeout;
    private final int retries;
    private final int backoff;
    private final CatalogTable table;

    GoogleSearchConsoleConfig(ReadonlyConfig config) {
        site = config.get(SITE);
        require(
                site != null
                        && site.length() <= 4096
                        && (site.startsWith("sc-domain:")
                                        && site.matches("sc-domain:[a-zA-Z0-9.-]+")
                                || site.matches("https?://[a-zA-Z0-9.-]+(:[0-9]+)?(/.*)?")),
                "site must be a URL-prefix property (https://host/path) or a Domain property (sc-domain:example.com)");
        try {
            sitePath = URLEncoder.encode(site, "UTF-8").replace("+", "%20");
        } catch (java.io.UnsupportedEncodingException e) {
            throw new IllegalArgumentException("GoogleSearchConsole site encoding failed");
        }
        startDate = config.get(START_DATE);
        endDate = config.get(END_DATE);
        LocalDate start = date(startDate);
        LocalDate end = date(endDate);
        require(!start.isAfter(end), "start_date must not follow end_date");
        require(start.plusDays(3660).isAfter(end), "date range must be at most 3660 days");
        dimensions = names(config.get(DIMENSIONS));
        require(dimensions.size() <= DIMENSION_NAMES.size(), "dimensions has invalid length");
        searchType = named(config.get(SEARCH_TYPE), SEARCH_TYPES, "search_type");
        dataState = named(config.get(DATA_STATE), DATA_STATES, "data_state");
        windowDays =
                range(
                        config.get(WINDOW_DAYS) == null ? 1 : config.get(WINDOW_DAYS),
                        1,
                        366,
                        "window_days");
        dayWindows = dimensions.contains("date");
        require(
                dayWindows || windowDays == 1,
                "window_days above 1 requires the date dimension; without it a window larger than one day would silently re-aggregate the whole range");
        keyFile = config.getOptional(KEY_FILE).orElse(null);
        String emulator = config.getOptional(EMULATOR_URL).orElse(null);
        require(
                (keyFile == null) != (emulator == null),
                "exactly one of service_account_key_file and emulator_url is required");
        if (keyFile != null) {
            require(!keyFile.trim().isEmpty(), "service_account_key_file must not be blank");
        }
        endpoint = emulator == null ? "https://www.googleapis.com" : emulator(emulator);
        rowLimit = range(config.get(ROW_LIMIT), 1, 25000, "row_limit");
        maxRows = range(config.get(MAX_ROWS), 1, 10000000, "max_report_rows");
        maxBytes = range(config.get(MAX_BYTES), 1024, 16777216, "max_response_bytes");
        timeout = range(config.get(TIMEOUT), 100, 120000, "request_timeout_ms");
        reportTimeout = range(config.get(REPORT_TIMEOUT), 100, 3600000, "report_timeout_ms");
        retries = range(config.get(RETRIES), 0, 5, "max_retries");
        backoff = range(config.get(BACKOFF), 1000, 120000, "max_retry_wait_ms");
        table = CatalogTableUtil.buildWithConfig(config);
        org.apache.seatunnel.api.table.type.SeaTunnelRowType schema = table.getSeaTunnelRowType();
        List<String> metrics = metricNames();
        List<String> expected = new ArrayList<>(dimensions);
        expected.addAll(metrics);
        require(
                Arrays.equals(schema.getFieldNames(), expected.toArray(new String[0])),
                "schema fields must exactly match dimensions followed by clicks, impressions, ctr, position, in order");
        for (int i = 0; i < expected.size(); i++) {
            Object type = i < dimensions.size() ? BasicType.STRING_TYPE : BasicType.DOUBLE_TYPE;
            require(
                    type.equals(schema.getFieldType(i)),
                    "schema types must be STRING dimensions and DOUBLE metrics");
        }
    }

    /** Fixed metric columns this connector always emits, in API response order. */
    static List<String> metricNames() {
        return Collections.unmodifiableList(
                Arrays.asList("clicks", "impressions", "ctr", "position"));
    }

    /** Query windows: one per window_days slice when grouped by date, otherwise the whole range. */
    List<Window> windows() {
        List<Window> result = new ArrayList<>();
        LocalDate start = date(startDate);
        LocalDate end = date(endDate);
        if (!dayWindows) {
            result.add(new Window(start, end));
            return result;
        }
        for (LocalDate from = start; !from.isAfter(end); ) {
            LocalDate to = from.plusDays(windowDays - 1);
            if (to.isAfter(end)) {
                to = end;
            }
            result.add(new Window(from, to));
            from = to.plusDays(1);
        }
        return result;
    }

    static final class Window implements Serializable {
        private static final long serialVersionUID = 1L;
        final String start;
        final String end;

        Window(LocalDate start, LocalDate end) {
            this.start = start.toString();
            this.end = end.toString();
        }

        @Override
        public String toString() {
            return start + ".." + end;
        }
    }

    private static List<String> names(List<String> values) {
        require(values != null, "dimensions is required");
        Set<String> unique = new HashSet<>();
        for (String name : values) {
            require(
                    name != null && DIMENSION_NAMES.contains(name) && unique.add(name),
                    "dimensions must contain unique names from "
                            + String.join(", ", DIMENSION_NAMES));
        }
        return Collections.unmodifiableList(new ArrayList<>(values));
    }

    private static String named(String value, List<String> allowed, String option) {
        require(allowed.contains(value), option + " must be one of " + String.join(", ", allowed));
        return value;
    }

    private static LocalDate date(String value) {
        require(
                value != null && value.matches("[0-9]{4}-[0-9]{2}-[0-9]{2}"),
                "dates must be absolute yyyy-MM-dd");
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException(
                    "GoogleSearchConsole dates must be valid calendar dates");
        }
    }

    private static String emulator(String value) {
        try {
            URI uri = URI.create(value);
            require(
                    "http".equals(uri.getScheme())
                            && uri.getHost() != null
                            && !uri.getHost().endsWith("googleapis.com")
                            && !uri.getHost().endsWith("google.com")
                            && uri.getUserInfo() == null
                            && uri.getQuery() == null
                            && uri.getFragment() == null
                            && (uri.getPath() == null
                                    || uri.getPath().isEmpty()
                                    || "/".equals(uri.getPath())),
                    "emulator_url must be a non-Google HTTP origin without credentials, path, query or fragment");
            return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "GoogleSearchConsole emulator_url must be a non-Google HTTP origin");
        }
    }

    private static int range(int value, int min, int max, String option) {
        require(value >= min && value <= max, option + " is outside its supported bounds");
        return value;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException("GoogleSearchConsole " + message);
        }
    }
}
