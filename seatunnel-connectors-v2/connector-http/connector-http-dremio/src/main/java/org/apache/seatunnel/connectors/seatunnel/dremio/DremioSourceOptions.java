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
package org.apache.seatunnel.connectors.seatunnel.dremio;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

/** Configuration options and validation rule for the Dremio source. */
final class DremioSourceOptions {
    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Raw Dremio access or authentication token, without an authorization prefix.");
    static final Option<DremioConfig.Deployment> DEPLOYMENT =
            Options.key("deployment")
                    .enumType(DremioConfig.Deployment.class)
                    .defaultValue(DremioConfig.Deployment.SOFTWARE)
                    .withDescription("Dremio Software instance or Dremio Cloud project.");
    static final Option<DremioConfig.AuthScheme> AUTH =
            Options.key("auth_scheme")
                    .enumType(DremioConfig.AuthScheme.class)
                    .defaultValue(DremioConfig.AuthScheme.BEARER)
                    .withDescription(
                            "Bearer or the legacy self-contained authentication token for Software only.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Dremio HTTPS origin without an API path. Required for Software.");
    static final Option<String> PROJECT =
            Options.key("project_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("UUID of the Dremio Cloud project. For Cloud only.");
    static final Option<Integer> ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription("Maximum attempts for the catalog read, including the first.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Catalog response deadline including retry delays and decoding.");
    static final Option<Integer> BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(16 * 1024 * 1024)
                    .withDescription("Maximum decoded response bytes for the root catalog.");
    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional inline PEM certificate chain for a private Dremio HTTPS origin.");

    static OptionRule rules() {
        return OptionRule.builder()
                .required(TOKEN)
                .optional(DEPLOYMENT, AUTH, ENDPOINT, PROJECT, ATTEMPTS, TIMEOUT, BYTES, TRUST)
                .build();
    }

    private DremioSourceOptions() {}
}
