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
package org.apache.seatunnel.connectors.seatunnel.commcare;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Checkpoint position for one application, namespace, time window and native offset.
 *
 * <p>Unfinished subdivisions are saved as ordered exclusive upper bounds. Completed form IDs enter
 * the case index and the split snapshot in the same collector transition.
 */
final class CommCareSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    static final int MAX_NAMESPACES = 1024;
    private static final int MAX_RANGE_DEPTH = 64;
    private static final Pattern DIGEST = Pattern.compile("[A-Za-z0-9_-]{43}");

    final String scope;
    final CommCarePhase phase;
    final Instant scanEnd;
    final List<CommCareForm> plan;
    final int formIndex;
    final Instant windowStart;
    final Instant windowEnd;
    final List<Instant> laterEnds;
    final int offset;
    final int requests;
    final Set<String> previousPageIds;
    final Set<String> formIds;
    final String fingerprint;
    final int published;

    private CommCareSplit(
            String scope,
            CommCarePhase phase,
            Instant scanEnd,
            List<CommCareForm> plan,
            int formIndex,
            Instant windowStart,
            Instant windowEnd,
            List<Instant> laterEnds,
            int offset,
            int requests,
            Set<String> previousPageIds,
            Set<String> formIds,
            String fingerprint,
            int published) {
        this.scope = scope;
        this.phase = phase;
        this.scanEnd = scanEnd;
        this.plan = plan;
        this.formIndex = formIndex;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.laterEnds = laterEnds;
        this.offset = offset;
        this.requests = requests;
        this.previousPageIds = previousPageIds;
        this.formIds = formIds;
        this.fingerprint = fingerprint;
        this.published = published;
    }

    static CommCareSplit first(CommCareConfig config) {
        Instant end = config.scanEnd();
        return fresh(
                config.scope,
                CommCarePhase.APPLICATION,
                end,
                List.of(),
                0,
                config.start,
                end,
                List.of(),
                0);
    }

    private static CommCareSplit fresh(
            String scope,
            CommCarePhase phase,
            Instant scanEnd,
            List<CommCareForm> plan,
            int formIndex,
            Instant start,
            Instant end,
            List<Instant> laterEnds,
            int requests) {
        return new CommCareSplit(
                scope, phase, scanEnd, plan, formIndex, start, end, laterEnds, 0, requests,
                Set.of(), Set.of(), null, 0);
    }

    @Override
    public String splitId() {
        return "commcare-application";
    }

    CommCareForm form() {
        return plan.get(formIndex);
    }

    /**
     * Captures the live form index at a committed page boundary.
     *
     * <p>Normal progress carries only positions. The reader materializes this immutable index on
     * snapshot and restores it before resuming either the remaining forms or the case intersection.
     */
    CommCareSplit snapshot(Set<String> ids) {
        return new CommCareSplit(
                scope,
                phase,
                scanEnd,
                plan,
                formIndex,
                windowStart,
                windowEnd,
                laterEnds,
                offset,
                requests,
                previousPageIds,
                ids,
                fingerprint,
                published);
    }

    CommCareSplit partial(String digest, int rows) {
        return new CommCareSplit(
                scope,
                phase,
                scanEnd,
                plan,
                formIndex,
                windowStart,
                windowEnd,
                laterEnds,
                offset,
                requests,
                previousPageIds,
                Set.of(),
                digest,
                rows);
    }

    CommCareSplit discovered(CommCareConfig config, List<CommCareForm> forms) {
        if (forms.isEmpty()) {
            return finished(config);
        }
        return fresh(
                scope,
                CommCarePhase.FORMS,
                scanEnd,
                List.copyOf(forms),
                0,
                config.start,
                scanEnd,
                List.of(),
                requests + 1);
    }

    CommCareSplit nextOffset(int next, Set<String> ids) {
        return new CommCareSplit(
                scope,
                phase,
                scanEnd,
                plan,
                formIndex,
                windowStart,
                windowEnd,
                laterEnds,
                next,
                requests + 1,
                Set.copyOf(ids),
                Set.of(),
                null,
                0);
    }

    /**
     * Bisects an oversized window before publishing any row from it.
     *
     * <p>A cohort that cannot be divided at the index precision fails explicitly.
     */
    CommCareSplit divide() throws CommCareReadException {
        long firstBucket = windowStart.toEpochMilli();
        long lastBucket = windowEnd.minusNanos(1000L).toEpochMilli();
        if (firstBucket == lastBucket || laterEnds.size() == MAX_RANGE_DEPTH) {
            throw phase.failure("an indexed_on millisecond cohort exceeds max_window_rows");
        }
        Instant pivot = Instant.ofEpochMilli(firstBucket + (lastBucket - firstBucket + 1) / 2);
        List<Instant> remaining = new ArrayList<>(laterEnds.size() + 1);
        remaining.add(windowEnd);
        remaining.addAll(laterEnds);
        return fresh(
                scope,
                phase,
                scanEnd,
                plan,
                formIndex,
                windowStart,
                pivot,
                List.copyOf(remaining),
                requests + 1);
    }

    CommCareSplit afterWindow(CommCareConfig config, boolean hasFormIds) {
        if (!laterEnds.isEmpty()) {
            return fresh(
                    scope,
                    phase,
                    scanEnd,
                    plan,
                    formIndex,
                    windowEnd,
                    laterEnds.get(0),
                    List.copyOf(laterEnds.subList(1, laterEnds.size())),
                    requests + 1);
        }
        if (phase == CommCarePhase.FORMS && formIndex + 1 < plan.size()) {
            return fresh(
                    scope,
                    phase,
                    scanEnd,
                    plan,
                    formIndex + 1,
                    config.start,
                    scanEnd,
                    List.of(),
                    requests + 1);
        }
        if (phase == CommCarePhase.FORMS && config.cases && hasFormIds) {
            return fresh(
                    scope,
                    CommCarePhase.CASES,
                    scanEnd,
                    List.of(),
                    0,
                    config.start,
                    scanEnd,
                    List.of(),
                    requests + 1);
        }
        return finished(config);
    }

    private CommCareSplit finished(CommCareConfig config) {
        return fresh(
                scope,
                CommCarePhase.DONE,
                scanEnd,
                List.of(),
                0,
                config.start,
                scanEnd,
                List.of(),
                requests + 1);
    }

    int limit(CommCareConfig config) {
        return phase == CommCarePhase.FORMS ? config.formLimit : config.caseLimit;
    }

    int windowCapacity(CommCareConfig config) {
        int page = limit(config);
        return config.windowRows - config.windowRows % page;
    }

    /**
     * Validates a restored split against its path, window and selection.
     *
     * <p>Malformed state is rejected before any new CommCare request.
     */
    void validate(CommCareConfig config) {
        if (!config.scope.equals(scope)) {
            throw CommCareConfig.invalid("checkpoint", "read scope changed");
        }
        if (phase == null
                || scanEnd == null
                || !CommCareConfig.validTime(scanEnd)
                || !scanEnd.isAfter(config.start)
                || (config.end != null && !config.end.equals(scanEnd))
                || !CommCareConfig.validTime(windowStart)
                || !CommCareConfig.validTime(windowEnd)
                || windowStart.isBefore(config.start)
                || !windowEnd.isAfter(windowStart)
                || windowEnd.isAfter(scanEnd)
                || laterEnds.size() > MAX_RANGE_DEPTH
                || requests < 0
                || requests > config.maxRequests
                || plan.size() > MAX_NAMESPACES
                || formIds.size() > config.maxFormIds
                || (!config.cases && !formIds.isEmpty())
                || formIds.stream().anyMatch(id -> !DIGEST.matcher(id).matches())
                || published < 0
                || published > limit(config)
                || (published == 0) != (fingerprint == null)
                || (fingerprint != null && !DIGEST.matcher(fingerprint).matches())) {
            throw CommCareConfig.invalid("checkpoint", "invalid scan state");
        }
        Instant previous = windowEnd;
        for (Instant end : laterEnds) {
            if (end == null
                    || !CommCareConfig.validTime(end)
                    || !end.isAfter(previous)
                    || end.isAfter(scanEnd)) {
                throw CommCareConfig.invalid("checkpoint", "invalid pending window");
            }
            previous = end;
        }
        if (!previous.equals(scanEnd)) {
            throw CommCareConfig.invalid("checkpoint", "window does not reach the scan end");
        }
        if (phase == CommCarePhase.FORMS) {
            Set<String> namespaces = new HashSet<>();
            if (formIndex < 0
                    || formIndex >= plan.size()
                    || plan.stream()
                            .anyMatch(
                                    form ->
                                            !CommCareForm.validNamespace(form.namespace)
                                                    || (form.label != null
                                                            && form.label.length() > 1024)
                                                    || !namespaces.add(form.namespace))) {
                throw CommCareConfig.invalid("checkpoint", "invalid form namespace plan");
            }
        } else if (formIndex != 0 || !plan.isEmpty()) {
            throw CommCareConfig.invalid("checkpoint", "unexpected form namespace plan");
        }
        if (phase == CommCarePhase.APPLICATION || phase == CommCarePhase.DONE) {
            if (!windowStart.equals(config.start)
                    || !windowEnd.equals(scanEnd)
                    || offset != 0
                    || !laterEnds.isEmpty()
                    || !formIds.isEmpty()
                    || !previousPageIds.isEmpty()
                    || published != 0
                    || (phase == CommCarePhase.APPLICATION && requests != 0)) {
                throw CommCareConfig.invalid("checkpoint", "invalid application or terminal state");
            }
        } else if ((phase == CommCarePhase.CASES && (!config.cases || formIds.isEmpty()))
                || offset < 0
                || offset >= windowCapacity(config)
                || offset % limit(config) != 0
                || previousPageIds.size() > limit(config)
                || (offset == 0 && !previousPageIds.isEmpty())) {
            throw CommCareConfig.invalid("checkpoint", "invalid page or case state");
        }
    }
}
