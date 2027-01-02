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
package org.apache.seatunnel.connectors.seatunnel.circleci;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.List;

final class CircleCiSourceOptions {
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("CircleCI personal API token.");

    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("CircleCI resources to read.");

    static final Option<String> ORG_ID =
            Options.key("org_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Organization UUID for context.");

    static final Option<String> ORG_SLUG =
            Options.key("org_slug")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Organization slug in vcs/organization form for pipelines.");

    static final Option<String> PROJECT_SLUG =
            Options.key("project_slug")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Project slug in vcs/organization/project form.");

    static final Option<List<String>> WORKFLOW_IDS =
            Options.key("workflow_ids")
                    .listType()
                    .noDefaultValue()
                    .withDescription(
                            "Workflow UUIDs for workflow, workflow jobs, or job discovery.");

    static final Option<Long> JOB_NUMBER =
            Options.key("job_number")
                    .longType()
                    .noDefaultValue()
                    .withDescription(
                            "Direct job number. If omitted, discover jobs from configured workflows.");

    static final Option<String> START_DATE =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive timestamp with an offset for dated records.");

    static final Option<String> END_DATE =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Exclusive timestamp with an offset for dated records.");

    static final Option<String> REPORTING_WINDOW =
            Options.key("reporting_window")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Insights summary reporting window. The provider default is last-90-days.");

    static final Option<Integer> MAX_JOBS =
            Options.key("max_jobs")
                    .intType()
                    .defaultValue(4096)
                    .withDescription("Maximum unique job numbers retained during discovery.");

    static final Option<Integer> MAX_REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(10000)
                    .withDescription("Maximum successful responses processed in one scan.");

    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts per request including the initial call.");

    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Page deadline in milliseconds including retries, transfer and decoding.");

    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded response bytes.");

    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional custom HTTPS origin requiring a worker-local trust file.");

    static final Option<String> TRUST_CERTIFICATE =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Worker-local PEM certificate file for a custom HTTPS origin.");

    private CircleCiSourceOptions() {}
}
