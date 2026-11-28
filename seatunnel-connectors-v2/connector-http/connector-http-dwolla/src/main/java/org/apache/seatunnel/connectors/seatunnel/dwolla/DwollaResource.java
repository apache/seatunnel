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
package org.apache.seatunnel.connectors.seatunnel.dwolla;

import java.util.List;
import java.util.regex.Pattern;

/**
 * Defines the native read-only resources and their exact HAL embedding keys.
 *
 * <p>Customer funding paths are constructed only from validated customer identities.
 */
enum DwollaResource {
    CUSTOMERS("customers", "customers", "/customers", true, true),
    FUNDING_SOURCES("funding_sources", "funding-sources", "/customers", false, true),
    EVENTS("events", "events", "/events", true, true),
    EXCHANGE_PARTNERS("exchange_partners", "exchange-partners", "/exchange-partners", false, true),
    CLASSIFICATIONS(
            "business-classifications",
            "business-classifications",
            "/business-classifications",
            false,
            false);

    private static final Pattern CUSTOMER_ID = Pattern.compile("[A-Za-z0-9._~-]{1,2048}");
    final String key;
    final String embedded;
    final String path;
    final boolean pageable;
    final boolean dated;

    DwollaResource(String key, String embedded, String path, boolean pageable, boolean dated) {
        this.key = key;
        this.embedded = embedded;
        this.path = path;
        this.pageable = pageable;
        this.dated = dated;
    }

    String path(String parent) {
        if (this == FUNDING_SOURCES) {
            if (!validCustomer(parent)) {
                throw failure("invalid customer partition");
            }
            return path + "/" + parent + "/funding-sources";
        }
        return path;
    }

    static boolean validCustomer(String id) {
        return id != null
                && !".".equals(id)
                && !"..".equals(id)
                && CUSTOMER_ID.matcher(id).matches();
    }

    static List<String> names() {
        return List.of(
                CUSTOMERS.key,
                FUNDING_SOURCES.key,
                EVENTS.key,
                EXCHANGE_PARTNERS.key,
                CLASSIFICATIONS.key);
    }

    static DwollaResource find(String key) {
        for (DwollaResource resource : values()) {
            if (resource.key.equals(key)) {
                return resource;
            }
        }
        throw DwollaConfig.invalid("resources");
    }

    DwollaException failure(String reason) {
        return new DwollaException(key + ": " + reason);
    }
}
