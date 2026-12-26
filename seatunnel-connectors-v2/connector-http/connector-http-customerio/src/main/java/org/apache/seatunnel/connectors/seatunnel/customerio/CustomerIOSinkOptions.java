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

package org.apache.seatunnel.connectors.seatunnel.customerio;

import org.apache.seatunnel.api.configuration.Option;

import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOOptions.integer;
import static org.apache.seatunnel.connectors.seatunnel.customerio.CustomerIOOptions.text;

/** Track API write options. */
final class CustomerIOSinkOptions {
    static final Option<String> USERNAME = text("username", "Customer.io Track API Site ID.");

    static final Option<String> PASSWORD = text("password", "Customer.io Track API key.");

    static final Option<String> OPERATION =
            text("operation", "Track API operation: person_identify or person_event.");

    static final Option<Integer> BATCH_SIZE =
            integer("batch_size", 100, "Maximum entries in a Track API batch.");

    private CustomerIOSinkOptions() {}
}
