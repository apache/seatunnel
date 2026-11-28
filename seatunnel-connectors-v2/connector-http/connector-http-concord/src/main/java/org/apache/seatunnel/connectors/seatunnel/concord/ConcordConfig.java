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
package org.apache.seatunnel.connectors.seatunnel.concord;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Binds Concord environment, credential, scope and scan limits.
 *
 * <p>The selected environment fixes the only network origin and is part of the restore scope.
 */
final class ConcordConfig implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern ID = Pattern.compile("[1-9][0-9]{0,18}");
    private static final Set<String> STATUSES =
            Set.of(
                    "DRAFT",
                    "VALIDATION",
                    "NEGOTIATION",
                    "SIGNING",
                    "UNKNOWN_CONTRACT",
                    "FUTURE_CONTRACT",
                    "CURRENT_CONTRACT",
                    "COMPLETED_CONTRACT",
                    "COMPLETED_CANCEL_CONTRACT",
                    "COMPLETED_CONTRACT_RENEWABLE",
                    "BROKEN",
                    "TRASHED",
                    "NEGO_INVITE",
                    "TEMPLATE",
                    "TEMPLATE_AUTO",
                    "TEMPLATE_SALESFORCE",
                    "TEMPLATE_HUBSPOT");

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Concord X-API-KEY credential for the selected environment.");
    static final Option<String> ENV =
            Options.key("env")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Concord environment: api for production or uat for sandbox.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .defaultValue(
                            List.of(
                                    "user_organizations",
                                    "agreements",
                                    "organization",
                                    "folders",
                                    "reports",
                                    "tags",
                                    "organization_members"))
                    .withDescription("Concord resources to read.");
    static final Option<List<String>> ORGANIZATIONS =
            Options.key("organization_ids")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription(
                            "Optional subset of visible numeric Concord organization IDs.");
    static final Option<List<String>> AGREEMENT_STATUSES =
            Options.key("agreement_statuses")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription(
                            "Optional Agreement stages. Empty uses Concord's default stage selection.");
    static final Option<Boolean> ARCHIVED =
            Options.key("include_archived_agreements")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription("Include archived agreements as well as inbox agreements.");
    static final Option<Boolean> INACTIVE =
            Options.key("include_inactive_members")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Include inactive members in organization_members.");
    static final Option<Boolean> INVITATIONS =
            Options.key("include_member_invitations")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Include pending invitations in organization_members.");
    static final Option<Integer> PAGE_SIZE =
            Options.key("page_size")
                    .intType()
                    .defaultValue(25)
                    .withDescription(
                            "Requested page size for agreements, reports and organization members.");
    static final Option<Integer> REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum number of committed provider responses.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts per read, including the initial attempt.");
    static final Option<Integer> INTERVAL =
            Options.key("min_request_interval_ms")
                    .intType()
                    .defaultValue(100)
                    .withDescription("Worker-local spacing after each HTTP attempt completes.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Deadline for one response including spacing, retries and decoding.");
    static final Option<Integer> BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded response bytes per request.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional worker-local X.509 PEM file for the environment origin.");

    final String token;
    final String environment;
    final String origin;
    final List<ConcordResource> children;
    final boolean emitOrganizations;
    final List<String> organizationIds;
    final List<String> statuses;
    final boolean archived;
    final boolean inactive;
    final boolean invitations;
    final int pageSize;
    final int maxRequests;
    final int attempts;
    final int interval;
    final int timeout;
    final int maxBytes;
    final String trustCertificate;
    final String scope;

    ConcordConfig(ReadonlyConfig input) {
        token = input.get(TOKEN);
        if (token == null
                || token.isEmpty()
                || token.length() > 4096
                || token.chars().anyMatch(c -> c < 33 || c > 126)) {
            throw invalid(TOKEN.key(), "expected a nonempty credential without whitespace");
        }
        environment = input.get(ENV);
        if ("api".equals(environment)) {
            origin = "https://api.concordnow.com";
        } else if ("uat".equals(environment)) {
            origin = "https://uat.concordnow.com";
        } else {
            throw invalid(ENV.key(), "expected api or uat");
        }
        Set<ConcordResource> selected = selection(input.get(RESOURCES));
        emitOrganizations = selected.remove(ConcordResource.USER_ORGANIZATIONS);
        children = List.copyOf(selected);
        organizationIds = organizations(input.get(ORGANIZATIONS));
        statuses = statuses(input.get(AGREEMENT_STATUSES));
        archived = input.get(ARCHIVED);
        inactive = input.get(INACTIVE);
        invitations = input.get(INVITATIONS);
        pageSize = range(input, PAGE_SIZE, 1, 1000);
        maxRequests = range(input, REQUESTS, 1, 20000);
        attempts = range(input, ATTEMPTS, 1, 6);
        interval = range(input, INTERVAL, 0, 240000);
        timeout = range(input, TIMEOUT, 100, 300000);
        if (timeout <= interval) {
            throw invalid(TIMEOUT.key(), "must exceed min_request_interval_ms");
        }
        maxBytes = range(input, BYTES, 1024, 32 * 1024 * 1024);
        trustCertificate = input.get(TRUST);
        if (trustCertificate != null && trustCertificate.isBlank()) {
            throw invalid(TRUST.key(), "expected a worker-local PEM file path");
        }
        scope =
                digest(
                        String.join(
                                "\n",
                                "concord-v1",
                                digest(token),
                                environment,
                                Boolean.toString(emitOrganizations),
                                children.toString(),
                                organizationIds.toString(),
                                statuses.toString(),
                                Boolean.toString(archived),
                                Boolean.toString(inactive),
                                Boolean.toString(invitations),
                                Integer.toString(pageSize),
                                Integer.toString(maxRequests),
                                Integer.toString(maxBytes),
                                Objects.toString(trustCertificate, "")));
    }

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN, ENV)
                .optional(
                        RESOURCES,
                        ORGANIZATIONS,
                        AGREEMENT_STATUSES,
                        ARCHIVED,
                        INACTIVE,
                        INVITATIONS,
                        PAGE_SIZE,
                        REQUESTS,
                        ATTEMPTS,
                        INTERVAL,
                        TIMEOUT,
                        BYTES,
                        TRUST)
                .build();
    }

    private static Set<ConcordResource> selection(List<String> names) {
        if (names == null || names.isEmpty() || names.size() > ConcordResource.values().length) {
            throw invalid(RESOURCES.key(), "choose at least one Concord resource");
        }
        Set<ConcordResource> selected = EnumSet.noneOf(ConcordResource.class);
        for (String name : names) {
            if (!selected.add(ConcordResource.from(name))) {
                throw invalid(RESOURCES.key(), "choose each resource only once");
            }
        }
        return selected;
    }

    private static List<String> organizations(List<String> ids) {
        if (ids == null || ids.isEmpty()) {
            return List.of();
        }
        if (ids.size() > ConcordSplit.MAX_ORGANIZATIONS) {
            throw invalid(ORGANIZATIONS.key(), "too many organization IDs");
        }
        Set<String> unique = new HashSet<>();
        for (String id : ids) {
            if (!organizationId(id) || !unique.add(id)) {
                throw invalid(
                        ORGANIZATIONS.key(), "expected distinct positive Int64 organization IDs");
            }
        }
        return sortedOrganizations(unique);
    }

    static List<String> sortedOrganizations(Set<String> ids) {
        return ids.stream()
                .sorted(Comparator.comparingLong(Long::parseLong))
                .collect(Collectors.toUnmodifiableList());
    }

    static boolean organizationId(String id) {
        if (id == null || !ID.matcher(id).matches()) {
            return false;
        }
        try {
            Long.parseLong(id);
            return true;
        } catch (NumberFormatException overflow) {
            return false;
        }
    }

    private static List<String> statuses(List<String> configured) {
        if (configured == null || configured.isEmpty()) {
            return List.of();
        }
        Set<String> unique = new HashSet<>();
        for (String status : configured) {
            if (status == null || !STATUSES.contains(status) || !unique.add(status)) {
                throw invalid(
                        AGREEMENT_STATUSES.key(), "expected distinct Concord agreement stages");
            }
        }
        return unique.stream().sorted().collect(Collectors.toUnmodifiableList());
    }

    private static int range(ReadonlyConfig input, Option<Integer> key, int min, int max) {
        int value = input.get(key);
        if (value < min || value > max) {
            throw invalid(key.key(), "expected a value from " + min + " to " + max);
        }
        return value;
    }

    static String digest(String value) {
        try {
            return Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(
                            MessageDigest.getInstance("SHA-256")
                                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException("SHA-256 is unavailable");
        }
    }

    static IllegalArgumentException invalid(String key, String reason) {
        return new IllegalArgumentException("Concord option " + key + ": " + reason);
    }
}
