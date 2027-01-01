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
package org.apache.seatunnel.connectors.seatunnel.coinapi;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiResource.OHLCV;
import static org.apache.seatunnel.connectors.seatunnel.coinapi.CoinApiResource.TRADES;

/**
 * Reads one bounded market-data interval and validates all native rows before publication.
 *
 * <p>The provider can truncate a response at the requested limit. No rows from a saturated response
 * are collected until smaller intervals establish that the rows are complete.
 */
final class CoinApiApi {
    private final CoinApiConfig config;
    private final CoinApiHttp http;

    CoinApiApi(CoinApiConfig config, CoinApiHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Reads a raw response and prepares its in-range rows and restore fingerprint.
     *
     * <p>Raw array size decides saturation, including any OHLCV bars outside the desired interval.
     */
    Page read(CoinApiResource resource, CoinApiSplit.Slice slice, long deadline)
            throws InterruptedException {
        String target =
                "/v1/"
                        + resource.route
                        + "/"
                        + config.encodedSymbol
                        + "/history"
                        + "?time_start="
                        + CoinApiConfig.format(slice.start)
                        + "&time_end="
                        + CoinApiConfig.format(slice.end)
                        + "&limit="
                        + config.limit;
        if (resource == OHLCV) {
            target += "&period_id=" + config.period;
        }
        JsonNode raw = http.request(resource, target, deadline);
        if (!raw.isArray()) {
            throw resource.failure("expected the native history array");
        }
        if (raw.size() > config.limit) {
            throw resource.failure("response exceeds the requested limit");
        }

        boolean saturated = raw.size() == config.limit;
        List<Row> rows = new ArrayList<>();
        Instant previous = null;
        for (JsonNode item : raw) {
            http.remaining(resource, deadline);
            if (!item.isObject()) {
                throw resource.failure("expected a market-data record object");
            }
            checkSymbol(resource, item.path("symbol_id"));
            Instant event = time(resource, item.path(resource.eventField), resource.eventField);
            if (previous != null && event.isBefore(previous)) {
                throw resource.failure("history timestamps are not in ascending order");
            }
            previous = event;
            if (resource == OHLCV) {
                validateCandleEnd(item, event);
            } else if (event.isBefore(slice.start) || event.isAfter(slice.end)) {
                throw resource.failure("event lies outside the requested time slice");
            }
            String nativeTradeId = resource == TRADES ? tradeId(item.path("uuid")) : null;
            if (!saturated && !event.isBefore(slice.start) && event.isBefore(slice.end)) {
                String eventTime = CoinApiConfig.format(event);
                String id = resource == OHLCV ? eventTime : nativeTradeId;
                rows.add(new Row(id, eventTime, item.toString()));
            }
        }
        http.remaining(resource, deadline);
        return new Page(rows, saturated, CoinApiConfig.hash(raw.toString()));
    }

    private void checkSymbol(CoinApiResource resource, JsonNode value) {
        if (!value.isMissingNode()
                && !value.isNull()
                && (!value.isTextual() || !config.symbol.equals(value.textValue()))) {
            throw resource.failure("record does not match the requested symbol");
        }
    }

    private static void validateCandleEnd(JsonNode candle, Instant start) {
        JsonNode end = candle.path("time_period_end");
        if (!end.isMissingNode()
                && !end.isNull()
                && !time(OHLCV, end, "time_period_end").isAfter(start)) {
            throw OHLCV.failure("invalid candle time range");
        }
    }

    private static Instant time(CoinApiResource resource, JsonNode value, String field) {
        if (!value.isTextual() || value.textValue().length() > 40) {
            throw resource.failure("missing or invalid " + field);
        }
        try {
            Instant instant = OffsetDateTime.parse(value.textValue()).toInstant();
            if (instant.getNano() % 100 != 0 || CoinApiConfig.format(instant).length() != 28) {
                throw resource.failure("invalid timestamp precision in " + field);
            }
            return instant;
        } catch (DateTimeParseException ex) {
            throw resource.failure("missing or invalid " + field);
        }
    }

    private static String tradeId(JsonNode value) {
        if (value.isMissingNode() || value.isNull()) {
            return null;
        }
        if (!value.isTextual()
                || value.textValue().isBlank()
                || value.textValue().length() > 4096
                || value.textValue().codePoints().anyMatch(Character::isISOControl)) {
            throw TRADES.failure("invalid native trade UUID");
        }
        return value.textValue();
    }

    /**
     * Holds one validated window response and the raw data fingerprint.
     *
     * <p>Saturated responses carry no publishable rows.
     */
    static final class Page {
        final List<Row> rows;
        final boolean saturated;
        final String digest;

        Page(List<Row> rows, boolean saturated, String digest) {
            this.rows = rows;
            this.saturated = saturated;
            this.digest = digest;
        }
    }

    /**
     * Carries the record identity, canonical timestamp and native JSON fields.
     *
     * <p>Quote rows keep multiplicity even when their timestamps and JSON values are equal.
     */
    static final class Row {
        final String id;
        final String eventTime;
        final String record;

        Row(String id, String eventTime, String record) {
            this.id = id;
            this.eventTime = eventTime;
            this.record = record;
        }
    }
}
