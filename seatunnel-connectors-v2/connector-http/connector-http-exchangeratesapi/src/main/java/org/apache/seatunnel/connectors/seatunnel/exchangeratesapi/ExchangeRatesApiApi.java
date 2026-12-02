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
package org.apache.seatunnel.connectors.seatunnel.exchangeratesapi;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.time.LocalDate;
import java.util.Iterator;
import java.util.Map;

/**
 * Validates one complete marketplace quote object without converting native rate precision.
 *
 * <p>History uses real dated endpoints; latest is one snapshot filtered by its native quote date.
 */
final class ExchangeRatesApiApi {
    private final ExchangeRatesApiConfig config;
    private final ExchangeRatesApiHttp http;

    ExchangeRatesApiApi(ExchangeRatesApiConfig config, ExchangeRatesApiHttp http) {
        this.config = config;
        this.http = http;
    }

    static String target(ExchangeRatesApiConfig config, ExchangeRatesApiSplit split) {
        String path = "/exchangerates_data/" + (config.latest ? "latest" : split.next.toString());
        String query = config.base == null ? "" : "base=" + config.base;
        if (!config.symbols.isEmpty())
            query += (query.isEmpty() ? "" : "&") + "symbols=" + String.join(",", config.symbols);
        return path + (query.isEmpty() ? "" : "?" + query);
    }

    /**
     * Validates one complete quote before returning a row or a filtered latest snapshot. The
     * operation deadline also covers validation of every returned rate.
     */
    Page read(ExchangeRatesApiSplit split, long deadline) throws InterruptedException {
        ExchangeRatesApiResource resource = ExchangeRatesApiResource.EXCHANGE_RATES;
        JsonNode root = http.request(resource, target(config, split), deadline);
        if (!root.isObject()
                || root.hasNonNull("error")
                || root.hasNonNull("success")
                        && (!root.path("success").isBoolean()
                                || !root.path("success").booleanValue()))
            throw resource.failure("provider reported an invalid or unsuccessful quote response");
        JsonNode nativeDate = root.path("date"),
                nativeBase = root.path("base"),
                rates = root.path("rates");
        if (!nativeDate.isTextual()
                || !nativeBase.isTextual()
                || !ExchangeRatesApiConfig.currency(nativeBase.textValue())
                || !rates.isObject()) throw resource.failure("invalid date base or rates shape");
        LocalDate date;
        try {
            date = ExchangeRatesApiConfig.date(nativeDate.textValue(), "date");
        } catch (IllegalArgumentException bad) {
            throw resource.failure("invalid native quote date");
        }
        if (config.latest ? date.isAfter(split.today) : !date.equals(split.next))
            throw resource.failure("native quote date does not match request scope");
        if (config.base != null && !config.base.equals(nativeBase.textValue()))
            throw resource.failure("native base does not match configured base");
        if (root.hasNonNull("historical")
                && (!root.path("historical").isBoolean()
                        || root.path("historical").booleanValue() == config.latest))
            throw resource.failure("invalid native historical marker");
        if (root.hasNonNull("timestamp")
                && (!root.path("timestamp").isIntegralNumber()
                        || root.path("timestamp").bigIntegerValue().signum() < 0))
            throw resource.failure("invalid native timestamp");
        if (rates.size() > config.maxRates)
            throw resource.failure("exceeded max_rates_per_response");
        Iterator<Map.Entry<String, JsonNode>> fields = rates.fields();
        while (fields.hasNext()) {
            http.remaining(deadline);
            Map.Entry<String, JsonNode> entry = fields.next();
            if (!ExchangeRatesApiConfig.currency(entry.getKey())
                    || !entry.getValue().isNull() && !entry.getValue().isNumber())
                throw resource.failure("invalid native rate member");
        }
        for (String symbol : config.symbols)
            if (!rates.has(symbol))
                throw resource.failure("requested symbol missing from native rates");
        http.remaining(deadline);
        if (config.latest
                && (date.isBefore(config.start)
                        || date.isAfter(split.end)
                        || config.ignoreWeekends && ExchangeRatesApiConfig.weekend(date)))
            return new Page(null);
        SeaTunnelRow row =
                new SeaTunnelRow(
                        new Object[] {
                            resource.key,
                            config.latest ? null : split.next.toString(),
                            date.toString(),
                            nativeBase.textValue(),
                            root.toString()
                        });
        row.setTableId(TablePath.DEFAULT.getFullName());
        return new Page(row);
    }
    /**
     * Contains one completely validated record or an explicitly filtered latest snapshot.
     *
     * <p>Publication and date advancement form one checkpoint-locked transition.
     */
    static final class Page {
        final SeaTunnelRow row;

        Page(SeaTunnelRow row) {
            this.row = row;
        }
    }
}
