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

import java.io.IOException;

/**
 * Reports safe InfluxDB v2 write or management diagnostics.
 *
 * <p>Provider payloads and original points are excluded, including when a batch partially applies.
 */
final class InfluxV2Exception extends IOException {
    private static final long serialVersionUID = 1L;
    final boolean unknown;

    InfluxV2Exception(String reason) {
        this(reason, false);
    }

    InfluxV2Exception(String reason, boolean unknown) {
        super("InfluxDBV2 sink: " + reason);
        this.unknown = unknown;
    }
}
