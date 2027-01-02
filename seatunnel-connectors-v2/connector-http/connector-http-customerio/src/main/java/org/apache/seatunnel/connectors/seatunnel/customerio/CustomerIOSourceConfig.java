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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;

import java.io.Serializable;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;

/**
 * Validates the selected resource and computes repeatable traversal and lookback bounds.
 *
 * <p>The established resource and bounds determine which serialized splits can be restored.
 */
final class CustomerIOSourceConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    static final long WINDOW = 30L * 86400;
    private static final long MAX_EPOCH = Instant.parse("9999-12-31T23:59:59Z").getEpochSecond();

    final CustomerIOTransport transport;
    final CustomerIOResource resource;
    final List<String> domains;
    final int pageSize;
    final int maxPages;
    final long first;
    final Long configuredEnd;
    // A regional host serves multiple workspaces. Bind every checkpoint, including a finished
    // split or a new window without a page digest, to the App key without storing it in state.
    final String scope;

    CustomerIOSourceConfig(ReadonlyConfig options) {
        transport = CustomerIOTransport.app(options);
        resource = CustomerIOResource.resolve(options.get(CustomerIOSourceOptions.RESOURCE));
        maxPages =
                CustomerIOTransport.integer(options, CustomerIOSourceOptions.MAX_PAGES, 1, 1000000);
        int nativePageSize = resource == CustomerIOResource.PEOPLE ? 1000 : resource.limit;
        int supportedSize = Math.max(0, nativePageSize);
        pageSize = options.getOptional(CustomerIOSourceOptions.PAGE_SIZE).orElse(supportedSize);
        if ((supportedSize > 0 && (pageSize < 1 || pageSize > supportedSize))
                || (supportedSize == 0
                        && options.getOptional(CustomerIOSourceOptions.PAGE_SIZE).isPresent())) {
            throw CustomerIOTransport.invalid(
                    "page_size is unsupported or outside the resource limit");
        }
        List<String> selectedDomains = options.get(CustomerIOSourceOptions.DOMAINS);
        if (resource == CustomerIOResource.ESP_SUPPRESSIONS
                && selectedDomains != null
                && !selectedDomains.isEmpty()) {
            if (selectedDomains.size() > 64
                    || new HashSet<>(selectedDomains).size() != selectedDomains.size()) {
                throw CustomerIOTransport.invalid(
                        "esp_suppression_domains requires up to 64 unique domains");
            }
            for (String domain : selectedDomains) {
                if (domain == null
                        || domain.length() > 253
                        || !domain.matches("[a-z0-9-]{1,63}(\\.[a-z0-9-]{1,63})+")) {
                    throw CustomerIOTransport.invalid("invalid esp_suppression_domains entry");
                }
            }
            domains = List.copyOf(selectedDomains);
        } else {
            domains = List.of("");
        }

        if (resource.cursor == null) {
            first = 0;
            configuredEnd = null;
        } else {
            long start =
                    date(
                            options.getOptional(CustomerIOSourceOptions.START_DATE).orElse(null),
                            "start_date",
                            0);
            String end = options.getOptional(CustomerIOSourceOptions.END_DATE).orElse(null);
            configuredEnd = end == null ? null : date(end, "end_date", 0);
            if (configuredEnd != null && configuredEnd < start) {
                throw CustomerIOTransport.invalid("end_date precedes start_date");
            }
            long watermark =
                    options.getOptional(CustomerIOSourceOptions.PREVIOUS_WATERMARK).orElse(0L);
            if (watermark < 0 || watermark > MAX_EPOCH) {
                throw CustomerIOTransport.invalid(
                        "previous_watermark is outside the Unix second range");
            }
            long lookback = 3600;
            if (resource == CustomerIOResource.MESSAGES) {
                lookback =
                        86400L
                                * CustomerIOTransport.integer(
                                        options, CustomerIOSourceOptions.MESSAGE_LOOKBACK, 1, 180);
            } else if (resource == CustomerIOResource.ACTIVITIES) {
                lookback =
                        86400L
                                * CustomerIOTransport.integer(
                                        options, CustomerIOSourceOptions.ACTIVITY_LOOKBACK, 1, 30);
            }
            first = Math.max(start, watermark - lookback);
        }
        scope =
                CustomerIOJson.hash(
                        transport.host,
                        transport.authorization,
                        resource.id,
                        Integer.toString(pageSize),
                        Integer.toString(maxPages),
                        Long.toString(first),
                        String.valueOf(configuredEnd),
                        String.join(",", domains));
    }

    long end(Instant now) {
        return configuredEnd == null
                ? now.getEpochSecond()
                : Math.min(configuredEnd, now.getEpochSecond());
    }

    static long windowEnd(long start, long end) {
        return Math.min(end, start + WINDOW - 1);
    }

    private static long date(String value, String option, long fallback) {
        if (value == null) {
            return fallback;
        }
        try {
            Instant instant = Instant.parse(value);
            if (instant.getNano() == 0
                    && instant.getEpochSecond() >= 0
                    && instant.getEpochSecond() <= MAX_EPOCH) {
                return instant.getEpochSecond();
            }
        } catch (DateTimeException ignored) {
            // Report the option rather than echoing its untrusted value.
        }
        throw CustomerIOTransport.invalid(option + " must be a whole-second ISO-8601 timestamp");
    }
}
