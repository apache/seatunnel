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

import java.util.List;

final class ConcordSourceOptions {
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

    private ConcordSourceOptions() {}
}
