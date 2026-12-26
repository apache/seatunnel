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
package org.apache.seatunnel.connectors.seatunnel.cjaffiliate;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.TextNode;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Encodes the advertiser GraphQL query and validates each result before collection.
 *
 * <p>The raw native record retains amounts, corrections and optional attributes as delivered.
 */
final class CjAffiliateApi {
    private static final String FIELDS =
            "commissionId advertiserId advertiserName postingDate original originalActionId "
                    + "orderId actionType actionStatus actionTrackerId actionTrackerName reviewedStatus "
                    + "publisherId publisherName websiteId websiteName adOwner aid source country "
                    + "clickDate clickReferringURL eventDate lockingDate lockingMethod "
                    + "initiatingBrowser initiatingDeviceName initiatingDeviceType concludingBrowser "
                    + "concludingDeviceName concludingDeviceType isCrossDevice coupon newToFile "
                    + "siteToStoreOffer correctionReason advCommissionAmountAdvCurrency advCommissionAmountUsd "
                    + "pubCommissionAmountPubCurrency pubCommissionAmountUsd cjFeeAdvCurrency cjFeeUsd "
                    + "saleAmountAdvCurrency saleAmountPubCurrency saleAmountUsd orderDiscountAdvCurrency "
                    + "orderDiscountOrigCurrency orderDiscountPubCurrency orderDiscountUsd";

    private final CjAffiliateConfig config;
    private final CjAffiliateHttp http;

    CjAffiliateApi(CjAffiliateConfig config, CjAffiliateHttp http) {
        this.config = config;
        this.http = http;
    }

    /**
     * Reads one complete native page with the current time bounds and optional continuation.
     *
     * <p>The page is validated before any commission becomes eligible for collection.
     */
    Page read(CjAffiliateSplit split, long deadline) throws InterruptedException {
        JsonNode root = http.request(query(split), deadline);
        JsonNode errors = root.get("errors");
        if (errors != null && (!errors.isArray() || !errors.isEmpty())) {
            throw new CjAffiliateException("GraphQL errors in commission response");
        }
        JsonNode payload = root.path("data").path("advertiserCommissions");
        JsonNode records = payload.path("records");
        int limit = integer(payload.path("limit"));
        if (!payload.isObject()
                || !records.isArray()
                || limit <= 0
                || limit > CjAffiliateConfig.PAGE_CAP
                || records.size() > limit
                || integer(payload.path("count")) != records.size()
                || !payload.path("payloadComplete").isBoolean()) {
            throw new CjAffiliateException("invalid commission page metadata");
        }
        boolean complete = payload.path("payloadComplete").booleanValue();
        JsonNode maximum = payload.path("maxCommissionId");
        String next = maximum.isTextual() ? maximum.textValue() : null;
        if ((!maximum.isMissingNode() && !maximum.isNull() && !CjAffiliateSplit.validId(next))
                || (!complete && !CjAffiliateSplit.validId(next))) {
            throw new CjAffiliateException("invalid maxCommissionId continuation");
        }

        List<Row> rows = new ArrayList<>(records.size());
        Set<String> ids = new HashSet<>();
        for (JsonNode record : records) {
            http.remaining(deadline);
            Row row = row(record, split);
            if (row.id.equals(split.cursor) || !ids.add(row.id)) {
                throw new CjAffiliateException("repeated commissionId in current page");
            }
            rows.add(row);
        }
        if (!complete
                && (split.seen.contains(CjAffiliateConfig.hash(next))
                        || !rows.isEmpty() && !next.equals(rows.get(rows.size() - 1).id))) {
            throw new CjAffiliateException("repeated or inconsistent maxCommissionId continuation");
        }
        String digest = CjAffiliateConfig.hash(payload.toString());
        http.remaining(deadline);
        return new Page(rows, complete ? null : next, digest);
    }

    private byte[] query(CjAffiliateSplit split) {
        StringBuilder query = new StringBuilder("query { advertiserCommissions(forAdvertisers: [");
        query.append(quoted(config.cid))
                .append("], sincePostingDate: ")
                .append(quoted(split.windowStart.toString()))
                .append(", beforePostingDate: ")
                .append(quoted(split.windowEnd.toString()));
        if (split.cursor != null) {
            query.append(", sinceCommissionId: ").append(quoted(split.cursor));
        }
        query.append(") { count limit payloadComplete maxCommissionId records { ")
                .append(FIELDS)
                .append(" } } }");
        return query.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static String quoted(String value) {
        return TextNode.valueOf(value).toString();
    }

    private static int integer(JsonNode value) {
        return value.isIntegralNumber() && value.canConvertToInt() ? value.intValue() : -1;
    }

    private Row row(JsonNode record, CjAffiliateSplit split) {
        String id = record.path("commissionId").textValue();
        String cid = record.path("advertiserId").textValue();
        String date = record.path("postingDate").textValue();
        JsonNode original = record.path("original");
        if (!record.isObject()
                || !CjAffiliateSplit.validId(id)
                || !config.cid.equals(cid)
                || date == null
                || date.length() > 50
                || !original.isBoolean()) {
            throw new CjAffiliateException(
                    "invalid commission identity, advertiserId, postingDate or original");
        }
        Instant posting;
        try {
            posting = OffsetDateTime.parse(date).toInstant();
        } catch (DateTimeException ex) {
            throw new CjAffiliateException("invalid postingDate");
        }
        if (posting.isBefore(split.windowStart) || !posting.isBefore(split.windowEnd)) {
            throw new CjAffiliateException("postingDate outside the requested window");
        }
        return new Row(id, cid, posting.toString(), original.booleanValue(), record.toString());
    }

    /**
     * Holds one complete validated response and its opaque continuation, when present.
     *
     * <p>A null continuation ends the current posting window.
     */
    static final class Page {
        final List<Row> rows;
        final String next;
        final String digest;

        Page(List<Row> rows, String next, String digest) {
            this.rows = rows;
            this.next = next;
            this.digest = digest;
        }
    }

    /**
     * Carries typed identity fields alongside the complete native commission JSON.
     *
     * <p>Decimal values and optional provider fields remain in the native JSON projection.
     */
    static final class Row {
        final String id;
        final String advertiser;
        final String postingDate;
        final boolean original;
        final String record;

        Row(String id, String advertiser, String postingDate, boolean original, String record) {
            this.id = id;
            this.advertiser = advertiser;
            this.postingDate = postingDate;
            this.original = original;
            this.record = record;
        }
    }
}
