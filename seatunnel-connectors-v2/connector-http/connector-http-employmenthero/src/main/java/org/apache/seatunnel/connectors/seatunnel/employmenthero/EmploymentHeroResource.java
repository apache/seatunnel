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
package org.apache.seatunnel.connectors.seatunnel.employmenthero;

import java.util.List;

/**
 * Defines ten native read collections and their actual organisation or employee ownership.
 *
 * <p>Dependencies are discovered even when their records are not selected for output.
 */
enum EmploymentHeroResource {
    ORGANISATIONS("organisations", "organisations", 0),
    EMPLOYEES("employees", "employees", 1),
    LEAVE_REQUESTS("leave_requests", "leave_requests", 1),
    EMPLOYEE_CERTIFICATIONS("employee_certifications", "certifications", 2),
    PAY_DETAILS("pay_details", "pay_details", 2),
    TEAMS("teams", "teams", 1),
    POLICIES("policies", "policies", 1),
    CERTIFICATIONS("certifications", "certifications", 1),
    CUSTOM_FIELDS("custom_fields", "custom_fields", 1),
    EMPLOYEE_CUSTOM_FIELDS("employee_custom_fields", "custom_fields", 2);
    final String key, path;
    final int level;

    EmploymentHeroResource(String key, String path, int level) {
        this.key = key;
        this.path = path;
        this.level = level;
    }

    static List<String> names() {
        return List.of(
                ORGANISATIONS.key,
                EMPLOYEES.key,
                LEAVE_REQUESTS.key,
                EMPLOYEE_CERTIFICATIONS.key,
                PAY_DETAILS.key,
                TEAMS.key,
                POLICIES.key,
                CERTIFICATIONS.key,
                CUSTOM_FIELDS.key,
                EMPLOYEE_CUSTOM_FIELDS.key);
    }

    static EmploymentHeroResource find(String key) {
        for (EmploymentHeroResource value : values()) if (value.key.equals(key)) return value;
        throw EmploymentHeroConfig.invalid("resources");
    }

    EmploymentHeroException failure(String reason) {
        return new EmploymentHeroException(key + ": " + reason);
    }
}
