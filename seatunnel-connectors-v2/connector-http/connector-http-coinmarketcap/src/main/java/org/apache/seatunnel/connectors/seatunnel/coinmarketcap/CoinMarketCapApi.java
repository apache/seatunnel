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
package org.apache.seatunnel.connectors.seatunnel.coinmarketcap;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapResource.CATEGORIES;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapResource.LISTING;
import static org.apache.seatunnel.connectors.seatunnel.coinmarketcap.CoinMarketCapResource.QUOTES;

/**
 * Issues current CoinMarketCap Pro reads and verifies their version-specific payloads.
 *
 * <p>Historical quote lookups preserve each matching cryptocurrency with its native time series.
 */
final class CoinMarketCapApi {
    private final CoinMarketCapConfig config;
    private final CoinMarketCapHttp http;

    CoinMarketCapApi(CoinMarketCapConfig config, CoinMarketCapHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Parses all data records after validating the transport and provider status.
     *
     * <p>The data fingerprint excludes status fields that change on every request.
     */
    Page read(CoinMarketCapResource resource, CoinMarketCapSplit position, long deadline)
            throws InterruptedException {
        JsonNode response = http.request(resource, query(resource, position), deadline);
        validateStatus(resource, response);
        JsonNode data = response.path("data");
        List<Row> rows = new ArrayList<>();
        if (resource == QUOTES && config.historical) {
            readHistoricalQuotes(data, rows, deadline);
        } else {
            if (!data.isArray()) {
                throw resource.failure("expected the native data array");
            }
            if (resource != QUOTES && data.size() > resource.pageLimit(config)) {
                throw resource.failure("response exceeds the requested page size");
            }
            Set<String> symbols = new HashSet<>();
            for (JsonNode item : data) {
                http.remaining(resource, deadline);
                Row row = row(resource, item);
                if (resource == QUOTES) {
                    String scope = lookupSymbol(row.symbol);
                    if (scope == null || !config.symbols.contains(scope)) {
                        throw QUOTES.failure("record does not match a requested symbol");
                    }
                    symbols.add(scope);
                }
                rows.add(row);
            }
            if (resource == QUOTES && symbols.size() != config.symbols.size()) {
                throw QUOTES.failure("requested symbol missing from the response");
            }
        }
        http.remaining(resource, deadline);
        String digest = CoinMarketCapConfig.hash(data.toString());
        if (!rows.isEmpty() && position.previous.contains(digest)) {
            throw resource.failure("repeated nonempty page");
        }
        return new Page(rows, digest, resource == QUOTES || rows.isEmpty());
    }

    private String query(CoinMarketCapResource resource, CoinMarketCapSplit position) {
        String path = resource.path(config.historical);
        if (resource == QUOTES) {
            path += "?symbol=" + encode(String.join(",", config.symbols)) + "&skip_invalid=false";
            if (config.historical) {
                path +=
                        "&count="
                                + config.quotesCount
                                + "&interval="
                                + config.quotesInterval
                                + "&time_end="
                                + encode(position.quoteEnd.toString());
                if (config.quotesStart != null) {
                    path += "&time_start=" + encode(config.quotesStart.toString());
                }
            }
        } else {
            path += "?start=" + position.offset + "&limit=" + resource.pageLimit(config);
            if (resource == LISTING && config.historical) {
                path += "&date=" + config.snapshotDate;
            }
        }
        if ((resource == QUOTES || resource == LISTING) && !config.conversions.isEmpty()) {
            path += "&convert=" + encode(String.join(",", config.conversions));
        }
        return path;
    }

    private void readHistoricalQuotes(JsonNode data, List<Row> rows, long deadline)
            throws InterruptedException {
        if (!data.isObject()) {
            throw QUOTES.failure("expected a historical quote map");
        }
        Set<String> keys = new HashSet<>();
        Iterator<Map.Entry<String, JsonNode>> fields = data.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            String symbol = lookupSymbol(field.getKey());
            if (!config.symbols.contains(symbol)
                    || !keys.add(symbol)
                    || !field.getValue().isArray()) {
                throw QUOTES.failure("invalid historical quote symbol or candidate array");
            }
            for (JsonNode item : field.getValue()) {
                http.remaining(QUOTES, deadline);
                Row row = row(QUOTES, item);
                if (!symbol.equals(lookupSymbol(row.symbol))) {
                    throw QUOTES.failure("record does not match its historical quote symbol");
                }
                rows.add(row);
            }
        }
        if (keys.size() != config.symbols.size()) {
            throw QUOTES.failure("requested symbol missing from the historical quote map");
        }
    }

    private Row row(CoinMarketCapResource resource, JsonNode item) {
        if (!item.isObject()) {
            throw resource.failure("expected a market record object");
        }
        JsonNode nativeId = item.path("id");
        String id;
        if (resource == CATEGORIES) {
            id = text(resource, nativeId, "id");
        } else {
            if (!nativeId.isIntegralNumber() || nativeId.bigIntegerValue().signum() <= 0) {
                throw resource.failure("missing or invalid numeric id");
            }
            id = nativeId.asText();
        }
        JsonNode nativeSymbol = item.path("symbol");
        String symbol =
                nativeSymbol.isMissingNode() || nativeSymbol.isNull()
                        ? null
                        : text(resource, nativeSymbol, "symbol");
        if (resource == QUOTES && config.historical) {
            JsonNode history = item.path("quotes");
            if (!history.isArray() || history.size() > config.quotesCount) {
                throw resource.failure("invalid historical quote observations");
            }
            for (JsonNode point : history) {
                if (!point.isObject()) {
                    throw resource.failure("expected a historical quote observation object");
                }
                validateQuote(resource, point.path("quote"), false);
            }
        } else if (resource == LISTING || resource == QUOTES) {
            validateQuote(resource, item.path("quote"), !config.historical);
        }
        return new Row(id, symbol, item.toString());
    }

    private static void validateQuote(
            CoinMarketCapResource resource, JsonNode quote, boolean array) {
        if (!quote.isMissingNode()
                && !quote.isNull()
                && (array ? !quote.isArray() : !quote.isObject())) {
            throw resource.failure("quote currencies do not match the operation version");
        }
    }

    private static void validateStatus(CoinMarketCapResource resource, JsonNode response) {
        if (!response.isObject()) {
            throw resource.failure("expected a CoinMarketCap response object");
        }
        JsonNode code = response.path("status").path("error_code");
        if (code.isIntegralNumber()) {
            if (code.bigIntegerValue().signum() == 0) {
                return;
            }
        } else if (code.isTextual() && code.textValue().matches("[0-9]{1,10}")) {
            if ("0".equals(code.textValue())) {
                return;
            }
        } else {
            throw resource.failure("missing or invalid provider status.error_code");
        }
        throw resource.failure("provider status.error_code indicates a failure");
    }

    private static String text(CoinMarketCapResource resource, JsonNode value, String field) {
        if (!value.isTextual()
                || value.textValue().isBlank()
                || value.textValue().length() > 4096
                || value.textValue().codePoints().anyMatch(Character::isISOControl)) {
            throw resource.failure("missing or invalid " + field);
        }
        return value.textValue();
    }

    private static String lookupSymbol(String symbol) {
        return symbol == null ? null : symbol.toUpperCase(Locale.ROOT);
    }

    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    /**
     * Carries validated records and the replay identity of a complete response.
     *
     * <p>The last response is either a symbol lookup or the empty page ending an offset scan.
     */
    static final class Page {
        final List<Row> rows;
        final String digest;
        final boolean last;

        Page(List<Row> rows, String digest, boolean last) {
            this.rows = rows;
            this.digest = digest;
            this.last = last;
        }
    }

    /**
     * Carries the native ID, optional ticker and original record fields in JSON.
     *
     * <p>Native conversion and historical prices stay inside the record.
     */
    static final class Row {
        final String id;
        final String symbol;
        final String record;

        Row(String id, String symbol, String record) {
            this.id = id;
            this.symbol = symbol;
            this.record = record;
        }
    }
}
