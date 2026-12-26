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
package org.apache.seatunnel.connectors.seatunnel.deputy;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Identifies the documented Deputy record collections and their native key fields.
 *
 * <p>Curated employee and personal views retain their exact routes and authorization scope.
 */
enum DeputyResource {
    LOCATIONS("locations", "Company", true),
    EMPLOYEES("employees", "/api/v1/supervise/employee", false),
    AWARD_LISTS("award_lists", "/api/v1/payroll/listAwardsLibrary", false),
    DEPARTMENTS("departments", "OperationalUnit", true),
    TIMESHEETS("timesheets", "/api/v1/my/timesheets", false),
    TASKS("tasks", "/api/v1/my/tasks", false),
    NEWS_FEED("news_feed", "/api/v1/my/memo", false),
    ADDRESSES("addresses", "Address", true),
    CATEGORIES("categories", "Category", true),
    COMMENTS("comments", "Comment", true),
    COMPANY_PERIODS("company_periods", "CompanyPeriod", true),
    EMPLOYEE_AGREEMENTS("employee_agreements", "EmployeeAgreement", true),
    EMPLOYEE("employee", "Employee", true);

    static final int NATIVE_LIMIT = 500;
    final String key;
    final String path;
    // POST is used only for documented read-only QUERY operations.
    final boolean query;

    DeputyResource(String key, String name, boolean query) {
        this.key = key;
        this.query = query;
        path = query ? "/api/v1/resource/" + name + "/QUERY" : name;
    }

    static List<String> names() {
        return List.copyOf(
                Arrays.stream(values()).map(resource -> resource.key).collect(Collectors.toList()));
    }

    static DeputyResource find(String key) {
        for (DeputyResource resource : values()) {
            if (resource.key.equals(key)) {
                return resource;
            }
        }
        throw DeputyConfig.invalid("resources");
    }

    /**
     * Reads the native record identity before a row is allowed to reach the collector.
     *
     * <p>Numeric keys are compared as signed integers and never traverse a floating-point value.
     */
    String id(JsonNode object) {
        if (!object.isObject()
                || object.hasNonNull("error")
                || object.path("success").isBoolean() && !object.path("success").booleanValue()) {
            throw failure("invalid native record or API error");
        }
        if (this == AWARD_LISTS) {
            String code = object.path("AwardCode").textValue();
            if (code == null
                    || code.isBlank()
                    || code.length() > 1024
                    || code.codePoints().anyMatch(Character::isISOControl)) {
                throw failure("invalid AwardCode");
            }
            return code;
        }
        JsonNode value = object.path("Id");
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) {
            throw failure("invalid numeric Id");
        }
        return Long.toString(value.longValue());
    }

    DeputyException failure(String reason) {
        return new DeputyException(key + ": " + reason);
    }
}
