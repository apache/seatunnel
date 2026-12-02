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

package org.apache.seatunnel.connectors.seatunnel.tableaucrm;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

/** Configuration options and validation rule advertised by the TableauSink factory. */
final class TableauSinkOptions {
    static final Option<String> INSTANCE =
            Options.key("instance_url")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce HTTPS tenant origin.");

    static final Option<String> VERSION =
            Options.key("api_version")
                    .stringType()
                    .defaultValue("66.0")
                    .withDescription("Pinned Salesforce REST API major version such as 66.0.");

    static final Option<TableauConfig.Auth> AUTH =
            Options.key("auth_mode")
                    .enumType(TableauConfig.Auth.class)
                    .defaultValue(TableauConfig.Auth.ACCESS_TOKEN)
                    .withDescription("OAuth access token or signed JWT bearer authentication.");

    static final Option<String> TOKEN =
            Options.key("token")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce OAuth access token in ACCESS_TOKEN mode.");

    static final Option<String> LOGIN =
            Options.key("login_url")
                    .stringType()
                    .defaultValue("https://login.salesforce.com")
                    .withDescription("Salesforce JWT audience and Salesforce login origin.");

    static final Option<String> CLIENT =
            Options.key("client_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce external client application consumer key.");

    static final Option<String> USER =
            Options.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce username authorized for the JWT application.");

    static final Option<String> KEY_FILE =
            Options.key("private_key_file")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Worker-local PKCS#8 RSA PEM signing key file.");

    static final Option<String> TRUST =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Optional worker-local TLS CA PEM file.");

    static final Option<String> DATASET =
            Options.key("dataset_alias")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Salesforce CRM Analytics dataset API alias.");

    static final Option<String> CONTAINER =
            Options.key("dataset_container")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Exact app developer name or Salesforce app ID.");

    static final Option<TableauConfig.Operation> OPERATION =
            Options.key("operation")
                    .enumType(TableauConfig.Operation.class)
                    .defaultValue(TableauConfig.Operation.APPEND)
                    .withDescription("Append, keyed delete, full overwrite, or upsert.");

    static final Option<String> METADATA =
            Options.key("metadata_json")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Native UTF-8 upload metadata matching input columns.");

    static final Option<Long> ROWS =
            Options.key("expected_rows")
                    .longType()
                    .noDefaultValue()
                    .withDescription("Exact total number of rows declared for OVERWRITE.");

    static final Option<Boolean> TIMESTAMP_ALIAS =
            Options.key("append_timestamp_to_alias")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Create a time-suffixed dataset for the declared overwrite.");

    static final Option<String> DATAFLOW =
            Options.key("dataflow_id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Optional existing configured dataflow to start after the upload.");

    static final Option<Integer> PART_BYTES =
            Options.key("part_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum compressed bytes per part, strictly below 10 MB.");

    static final Option<Integer> BATCH_BYTES =
            Options.key("max_upload_bytes")
                    .intType()
                    .defaultValue(33554432)
                    .withDescription("Maximum uncompressed bytes staged into one upload.");

    static final Option<Integer> REQUEST_TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Deadline for one request and any permitted read-only retries.");

    static final Option<Integer> PROCESS_TIMEOUT =
            Options.key("process_timeout_ms")
                    .intType()
                    .defaultValue(120000)
                    .withDescription(
                            "Total deadline for processing and polling one accepted upload.");

    static final Option<Integer> POLL_INTERVAL =
            Options.key("poll_interval_ms")
                    .intType()
                    .defaultValue(1000)
                    .withDescription("Minimum interval between upload status reads.");

    static final Option<Integer> ATTEMPTS =
            Options.key("read_attempts")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Maximum attempts per read, including the first.");

    static OptionRule rules() {
        return OptionRule.builder()
                .required(INSTANCE, DATASET)
                .optional(
                        VERSION,
                        AUTH,
                        TOKEN,
                        LOGIN,
                        CLIENT,
                        USER,
                        KEY_FILE,
                        TRUST,
                        CONTAINER,
                        OPERATION,
                        METADATA,
                        ROWS,
                        TIMESTAMP_ALIAS,
                        DATAFLOW,
                        PART_BYTES,
                        BATCH_BYTES,
                        REQUEST_TIMEOUT,
                        PROCESS_TIMEOUT,
                        POLL_INTERVAL,
                        ATTEMPTS)
                .build();
    }

    private TableauSinkOptions() {}
}
