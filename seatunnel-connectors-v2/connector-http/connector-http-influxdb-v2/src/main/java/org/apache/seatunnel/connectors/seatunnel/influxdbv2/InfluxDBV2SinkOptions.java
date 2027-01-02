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
package org.apache.seatunnel.connectors.seatunnel.influxdbv2;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/**
 * Defines the native InfluxDB v2 connection, point mapping, and delivery limits.
 *
 * <p>The native API token uses the standard masked option.
 */
public final class InfluxDBV2SinkOptions {
    public static final Option<String> URL = text("url", "InfluxDB v2 HTTP or HTTPS origin.");
    public static final Option<String> TOKEN = text("token", "InfluxDB v2 API token.");
    public static final Option<String> ORGANIZATION =
            text("organization", "Native InfluxDB organization name.");
    public static final Option<String> ORGANIZATION_ID =
            text("organization_id", "Native hexadecimal InfluxDB organization ID.");
    public static final Option<String> BUCKET =
            text("bucket", "Name of the native InfluxDB destination bucket.");
    public static final Option<String> MEASUREMENT =
            text("measurement", "Fixed native measurement name.");
    public static final Option<String> MEASUREMENT_FIELD =
            text("measurement_field", "String field containing each row's measurement.");
    public static final Option<String> TIME_FIELD =
            text(
                    "time_field",
                    "Typed timestamp or integral UNIX time field. Omit for the writer's processing time.");
    public static final Option<String> PRECISION =
            Options.key("precision")
                    .stringType()
                    .defaultValue("ns")
                    .withDescription("Timestamp precision: ns, us, ms, or s.");
    public static final Option<List<String>> TAG_FIELDS =
            Options.key("tag_fields")
                    .listType()
                    .defaultValue(List.of())
                    .withDescription("Input columns or nested paths written as string tags.");
    public static final Option<List<String>> VALUE_FIELDS =
            Options.key("value_fields")
                    .listType()
                    .noDefaultValue()
                    .withDescription(
                            "Input columns or nested paths written as typed field values.");
    public static final Option<Boolean> CREATE_BUCKET =
            Options.key("create_bucket")
                    .booleanType()
                    .defaultValue(false)
                    .withDescription("Create the exact destination bucket when it is absent.");
    public static final Option<Long> RETENTION_SECONDS =
            Options.key("retention_seconds")
                    .longType()
                    .defaultValue(0L)
                    .withDescription(
                            "New bucket retention in seconds. Zero retains data indefinitely.");
    public static final Option<Integer> BATCH_ROWS =
            number("batch_rows", 1000, "Maximum point count per native write.");
    public static final Option<Integer> BATCH_BYTES =
            number("batch_bytes", 1048576, "Maximum uncompressed UTF-8 bytes per native write.");
    public static final Option<Integer> CONNECT_TIMEOUT =
            number("connect_timeout_ms", 10000, "TCP connection timeout.");
    public static final Option<Integer> REQUEST_TIMEOUT =
            number("request_timeout_ms", 30000, "Deadline for a single HTTP attempt.");
    public static final Option<Integer> OPERATION_TIMEOUT =
            number(
                    "operation_timeout_ms",
                    120000,
                    "Deadline for flush, provisioning, and retries.");
    public static final Option<Integer> RETRIES =
            number("max_retries", 3, "Additional attempts for recognized retryable responses.");
    public static final Option<Integer> RETRY_DELAY =
            number("max_retry_delay_ms", 60000, "Maximum accepted throttle delay.");
    public static final Option<String> TRUST_CERTIFICATE =
            text(
                    "tls_trust_certificate",
                    "Optional sink-local PEM or base64 DER X.509 trust anchor.");

    private InfluxDBV2SinkOptions() {}

    static OptionRule rule() {
        return OptionRule.builder()
                .required(URL, TOKEN, BUCKET, VALUE_FIELDS)
                .exclusive(ORGANIZATION, ORGANIZATION_ID)
                .exclusive(MEASUREMENT, MEASUREMENT_FIELD)
                .optional(
                        TIME_FIELD,
                        PRECISION,
                        TAG_FIELDS,
                        CREATE_BUCKET,
                        RETENTION_SECONDS,
                        BATCH_ROWS,
                        BATCH_BYTES,
                        CONNECT_TIMEOUT,
                        REQUEST_TIMEOUT,
                        OPERATION_TIMEOUT,
                        RETRIES,
                        RETRY_DELAY,
                        TRUST_CERTIFICATE)
                .build();
    }

    private static Option<String> text(String key, String description) {
        return Options.key(key).stringType().noDefaultValue().withDescription(description);
    }

    private static Option<Integer> number(String key, int value, String description) {
        return Options.key(key).intType().defaultValue(value).withDescription(description);
    }
}
