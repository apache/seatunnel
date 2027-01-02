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
package org.apache.seatunnel.connectors.seatunnel.cimis;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;
import org.apache.seatunnel.api.configuration.util.OptionRule;

import java.util.List;

/** Configuration options and validation rule for the Cimis source. */
final class CimisSourceOptions {
    static final Option<String> ACCESS_KEY =
            Options.key("access_key")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("CIMIS API Management subscription key.");
    static final Option<List<String>> RESOURCES =
            Options.key("resources")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Selected CIMIS station, ZIP or weather data resources.");
    static final Option<String> TARGET_TYPE =
            Options.key("target_type")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Weather selector: station_numbers, zip_codes, coordinates or addresses.");
    static final Option<List<String>> TARGETS =
            Options.key("targets")
                    .listType()
                    .noDefaultValue()
                    .withDescription(
                            "One or more site, ZIP, coordinate or address values of the selected type.");
    static final Option<String> START =
            Options.key("start_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive first CIMIS calendar date, yyyy-MM-dd.");
    static final Option<String> END =
            Options.key("end_date")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("Inclusive last CIMIS calendar date, yyyy-MM-dd.");
    static final Option<String> UNIT =
            Options.key("unit_of_measure")
                    .stringType()
                    .defaultValue("E")
                    .withDescription("E for English units or M for metric units.");
    static final Option<String> ZIP_PREFERENCE =
            Options.key("zip_preference")
                    .stringType()
                    .defaultValue("SCS")
                    .withDescription("Preferred provider for daily ZIP targets, SCS or WSN.");
    static final Option<List<String>> DAILY =
            Options.key("daily_data_items")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Requested current daily CIMIS data items.");
    static final Option<List<String>> HOURLY =
            Options.key("hourly_data_items")
                    .listType()
                    .noDefaultValue()
                    .withDescription("Requested current hourly station data items.");
    static final Option<Integer> SLICE_DAYS =
            Options.key("slice_days")
                    .intType()
                    .defaultValue(31)
                    .withDescription("Maximum number of calendar days per target request.");
    static final Option<Integer> MAX_REQUESTS =
            Options.key("max_requests")
                    .intType()
                    .defaultValue(100000)
                    .withDescription(
                            "Maximum completed reference and weather responses or safe volume subdivisions processed in a scan.");
    static final Option<Integer> MAX_ATTEMPTS =
            Options.key("max_attempts")
                    .intType()
                    .defaultValue(4)
                    .withDescription(
                            "Maximum attempts per page including the initial HTTPS request.");
    static final Option<Integer> TIMEOUT =
            Options.key("request_timeout_ms")
                    .intType()
                    .defaultValue(30000)
                    .withDescription(
                            "Total page acquisition budget in milliseconds, including retries.");
    static final Option<Integer> MAX_BYTES =
            Options.key("max_response_bytes")
                    .intType()
                    .defaultValue(8388608)
                    .withDescription("Maximum decoded bytes in one successful page response.");
    static final Option<String> ENDPOINT =
            Options.key("endpoint")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Custom HTTPS origin that requires a worker-local trust certificate.");
    static final Option<String> TRUST_CERTIFICATE =
            Options.key("trust_certificate")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Worker-local PEM certificate for the configured custom origin.");

    static OptionRule rules() {
        return OptionRule.builder()
                .required(ACCESS_KEY, RESOURCES)
                .optional(
                        TARGET_TYPE,
                        TARGETS,
                        START,
                        END,
                        UNIT,
                        ZIP_PREFERENCE,
                        DAILY,
                        HOURLY,
                        SLICE_DAYS,
                        MAX_REQUESTS,
                        MAX_ATTEMPTS,
                        TIMEOUT,
                        MAX_BYTES,
                        ENDPOINT,
                        TRUST_CERTIFICATE)
                .build();
    }

    private CimisSourceOptions() {}
}
