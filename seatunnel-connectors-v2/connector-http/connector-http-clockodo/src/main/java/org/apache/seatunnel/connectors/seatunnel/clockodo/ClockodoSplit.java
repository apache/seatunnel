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
package org.apache.seatunnel.connectors.seatunnel.clockodo;

import org.apache.seatunnel.api.source.SourceSplit;

import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Stores one account scan and the active collection or child position.
 *
 * <p>Frozen dates, checked paging counts, and digests allow replay without storing native records.
 */
final class ClockodoSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    private final String scope;
    private final int stageCount;
    final LocalDate startDate;
    final LocalDate endDate;
    final Instant entrySince;
    final Instant entryUntil;
    final List<Integer> years;

    final Position primary = new Position();
    final Position secondary = new Position();

    int resourceIndex;
    int yearIndex;
    int child;
    int acceptedPages;
    boolean userEmitted;
    LocalDate workStart;

    ClockodoSplit(
            ClockodoConfig config,
            LocalDate startDate,
            LocalDate endDate,
            Instant entrySince,
            Instant entryUntil,
            List<Integer> years) {
        this(config.scope, config.stages.size(), startDate, endDate, entrySince, entryUntil, years);
        skipEmptyEntryWindow(config);
    }

    private ClockodoSplit(
            String scope,
            int stageCount,
            LocalDate startDate,
            LocalDate endDate,
            Instant entrySince,
            Instant entryUntil,
            List<Integer> years) {
        this.scope = scope;
        this.stageCount = stageCount;
        this.startDate = startDate;
        this.endDate = endDate;
        this.entrySince = entrySince;
        this.entryUntil = entryUntil;
        this.years = List.copyOf(years);
        this.workStart = startDate;
    }

    @Override
    public String splitId() {
        return "clockodo-account";
    }

    boolean finished() {
        return resourceIndex == stageCount;
    }

    int year() {
        return years.get(yearIndex);
    }

    LocalDate workEnd() {
        LocalDate planned = workStart.plusDays(30);
        return planned.isBefore(endDate) ? planned : endDate;
    }

    /**
     * Copies the current state before it is handed to the engine.
     *
     * <p>Subsequent cursor, parent, or year changes do not mutate the snapshot.
     */
    ClockodoSplit copy() {
        ClockodoSplit saved =
                new ClockodoSplit(
                        scope, stageCount, startDate, endDate, entrySince, entryUntil, years);
        saved.resourceIndex = resourceIndex;
        saved.yearIndex = yearIndex;
        saved.child = child;
        saved.acceptedPages = acceptedPages;
        saved.userEmitted = userEmitted;
        saved.workStart = workStart;
        saved.primary.copyFrom(primary);
        saved.secondary.copyFrom(secondary);
        return saved;
    }

    /**
     * Rejects incompatible scopes and malformed checkpoint positions before any read.
     *
     * <p>A stored page's digest is verified separately when its response is replayed.
     */
    void validate(ClockodoConfig config) {
        if (!config.scope.equals(scope)) {
            throw failure("credential, resource, paging, or calendar scope changed");
        }
        if (stageCount != config.stages.size()
                || resourceIndex < 0
                || resourceIndex > stageCount
                || yearIndex < 0
                || yearIndex >= years.size()
                || child < 0
                || child > config.userChildren.size()
                || acceptedPages < primary.confirmed() + secondary.confirmed()
                || acceptedPages > config.scanPages
                || startDate == null
                || endDate == null
                || startDate.isAfter(endDate)
                || config.startDate != null && !startDate.equals(config.startDate)
                || config.endDate != null && !endDate.equals(config.endDate)
                || config.years.isEmpty() && years.size() != 1
                || !config.years.isEmpty() && !years.equals(config.years)
                || entrySince == null
                || entryUntil == null
                || entrySince.isAfter(entryUntil)
                || !entrySince.atOffset(ZoneOffset.UTC).toLocalDate().equals(startDate)
                || config.preciseStart != null && !config.preciseStart.equals(entrySince)
                || config.preciseStart == null
                        && !entrySince.equals(startDate.atStartOfDay().toInstant(ZoneOffset.UTC))
                || entryUntil.isBefore(endDate.atStartOfDay().toInstant(ZoneOffset.UTC))
                || entryUntil.isAfter(endDate.plusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC))
                || workStart == null
                || workStart.isBefore(startDate)
                || workStart.isAfter(endDate)
                || (workStart.toEpochDay() - startDate.toEpochDay()) % 31 != 0) {
            throw failure("invalid calendar or scan position");
        }
        if (finished()) {
            if (!primary.initial()
                    || !secondary.initial()
                    || userEmitted
                    || child != 0
                    || yearIndex != 0) {
                throw failure("invalid completed position");
            }
            return;
        }
        ClockodoResource resource = config.stages.get(resourceIndex);
        primary.validate(config, resource);
        if (!resource.perYear() && yearIndex != 0
                || resource != ClockodoResource.USERS && userEmitted
                || !userEmitted
                        && (child != 0 || !secondary.initial() || !workStart.equals(startDate))
                || userEmitted
                        && (primary.digest == null
                                || config.userChildren.isEmpty()
                                || primary.row
                                        == Math.min(
                                                config.pageSize, ClockodoResource.USERS.pageCap))) {
            throw failure("invalid resource or user position");
        }
        if (child < config.userChildren.size() && userEmitted) {
            ClockodoResource childResource = config.userChildren.get(child);
            if (childResource != ClockodoResource.WORK_TIMES && !workStart.equals(startDate)) {
                throw failure("invalid work-time position");
            }
            secondary.validate(config, childResource);
        } else if (!secondary.initial() || !workStart.equals(startDate)) {
            throw failure("invalid child position");
        }
    }

    void nextResource(ClockodoConfig config) {
        ++resourceIndex;
        yearIndex = 0;
        primary.reset();
        skipEmptyEntryWindow(config);
    }

    private void skipEmptyEntryWindow(ClockodoConfig config) {
        if (!finished()
                && config.stages.get(resourceIndex) == ClockodoResource.ENTRIES
                && !entryUntil.isAfter(entrySince)) {
            ++resourceIndex;
        }
    }

    private static boolean validHash(String value) {
        return value != null
                && value.length() == 64
                && value.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f');
    }

    private static ClockodoResource.Failure failure(String reason) {
        return new ClockodoResource.Failure("checkpoint", reason);
    }

    /**
     * Keeps a page number, response digest, and counts established by the provider response.
     *
     * <p>Prior nonempty pages keep only their content fingerprints.
     */
    static final class Position implements Serializable {
        private static final long serialVersionUID = 1L;

        int page = 1;
        int row;
        int pages = -1;
        long total = -1;
        long consumed;
        String digest;
        final Set<String> seen = new HashSet<>();

        int confirmed() {
            return page - 1 + (digest == null ? 0 : 1);
        }

        boolean initial() {
            return page == 1
                    && row == 0
                    && pages == -1
                    && total == -1
                    && consumed == 0
                    && digest == null
                    && seen.isEmpty();
        }

        void copyFrom(Position old) {
            page = old.page;
            row = old.row;
            pages = old.pages;
            total = old.total;
            consumed = old.consumed;
            digest = old.digest;
            seen.addAll(old.seen);
        }

        void validate(ClockodoConfig config, ClockodoResource resource) {
            int limit =
                    resource.paged()
                            ? Math.min(config.pageSize, resource.pageCap)
                            : config.maxItems;
            if (page < 1
                    || page > config.maxPages
                    || row < 0
                    || row > limit
                    || digest == null && row != 0
                    || digest != null && !validHash(digest)
                    || seen.size() > page - 1
                    || seen.stream().anyMatch(value -> !validHash(value))) {
                throw failure("invalid saved page or row");
            }
            if (!resource.paged()) {
                if (page != 1 || pages != -1 || total != -1 || consumed != 0) {
                    throw failure("paging state on an unpaginated operation");
                }
            } else if (page == 1 && digest == null
                    ? !initial()
                    : pages < 0
                            || pages > config.maxPages
                            || page > Math.max(1, pages)
                            || total < 0
                            || consumed < 0
                            || consumed + row > total
                            || consumed > (long) (page - 1) * limit) {
                throw failure("invalid saved paging totals");
            }
        }

        void nextPage(int count, String identity) {
            ++page;
            row = 0;
            consumed += count;
            digest = null;
            if (count > 0) {
                seen.add(identity);
            }
        }

        void reset() {
            page = 1;
            row = 0;
            pages = -1;
            total = -1;
            consumed = 0;
            digest = null;
            seen.clear();
        }
    }
}
