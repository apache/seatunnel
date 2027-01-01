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

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashSet;
import java.util.Set;

/**
 * Stores a bounded posting window, continuation cursor and published row position.
 *
 * <p>The raw page stays outside checkpoint state. Its fingerprint pins partially emitted pages.
 */
final class CjAffiliateSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    private final String scope;
    final Instant upperBound;

    // Only the current cursor is kept verbatim. Previous cursor fingerprints detect cycles.
    Instant windowStart;
    Instant windowEnd;
    String cursor;
    int page;
    int row;
    int acceptedPages;
    String digest;
    final Set<String> seen = new HashSet<>();

    CjAffiliateSplit(CjAffiliateConfig config, Instant upperBound) {
        this(config.scope, upperBound);
        windowStart = config.start;
        windowEnd = endOfWindow(config.windowDays);
    }

    private CjAffiliateSplit(String scope, Instant upperBound) {
        this.scope = scope;
        this.upperBound = upperBound;
    }

    @Override
    public String splitId() {
        return "cj-affiliate-commissions";
    }

    boolean finished() {
        return upperBound.equals(windowStart);
    }

    /**
     * Detaches a checkpoint position from subsequent cursor and row mutations.
     *
     * <p>The cursor history is copied so a later page transition cannot change saved state.
     */
    CjAffiliateSplit copy() {
        CjAffiliateSplit copy = new CjAffiliateSplit(scope, upperBound);
        copy.windowStart = windowStart;
        copy.windowEnd = windowEnd;
        copy.cursor = cursor;
        copy.page = page;
        copy.row = row;
        copy.acceptedPages = acceptedPages;
        copy.digest = digest;
        copy.seen.addAll(seen);
        return copy;
    }

    /**
     * Verifies saved scope and position before a restored reader can issue requests.
     *
     * <p>The provider page digest is checked after the same query is sent during replay.
     */
    void validate(CjAffiliateConfig config) {
        if (!config.scope.equals(scope)) {
            throw new CjAffiliateException(
                    "checkpoint credentials, advertiser or posting scope changed");
        }
        if (upperBound == null
                || windowStart == null
                || windowEnd == null
                || upperBound.getNano() != 0
                || windowStart.getNano() != 0
                || upperBound.isBefore(config.start)
                || config.end != null && !config.end.equals(upperBound)
                || windowStart.isBefore(config.start)
                || windowStart.isAfter(upperBound)
                || !windowEnd.equals(endOfWindow(config.windowDays))
                || !finished()
                        && Duration.between(config.start, windowStart).getSeconds()
                                        % (86400L * config.windowDays)
                                != 0
                || page < 0
                || page >= config.maxWindowPages
                || acceptedPages < page + (digest == null ? 0 : 1)
                || acceptedPages > config.scanPages
                || row < 0
                || row > CjAffiliateConfig.PAGE_CAP
                || digest == null && row != 0
                || digest != null && !validHash(digest)
                || seen.size() != page
                || seen.stream().anyMatch(value -> !validHash(value))
                || (cursor == null) != (page == 0)
                || cursor != null
                        && (!validId(cursor) || !seen.contains(CjAffiliateConfig.hash(cursor)))
                || finished() && (page != 0 || digest != null)) {
            throw new CjAffiliateException("invalid checkpoint window or page position");
        }
    }

    void nextPage(String next) {
        cursor = next;
        seen.add(CjAffiliateConfig.hash(next));
        ++page;
        row = 0;
        digest = null;
    }

    void nextWindow(int days) {
        windowStart = windowEnd;
        windowEnd = endOfWindow(days);
        cursor = null;
        page = 0;
        row = 0;
        digest = null;
        seen.clear();
    }

    private Instant endOfWindow(int days) {
        return Duration.between(windowStart, upperBound).compareTo(Duration.ofDays(days)) <= 0
                ? upperBound
                : windowStart.plus(days, ChronoUnit.DAYS);
    }

    static boolean validId(String value) {
        return value != null
                && !value.isBlank()
                && value.length() <= 512
                && value.codePoints()
                        .noneMatch(c -> Character.isISOControl(c) || c >= 0xd800 && c <= 0xdfff);
    }

    private static boolean validHash(String value) {
        return value != null
                && value.length() == 64
                && value.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f');
    }
}
