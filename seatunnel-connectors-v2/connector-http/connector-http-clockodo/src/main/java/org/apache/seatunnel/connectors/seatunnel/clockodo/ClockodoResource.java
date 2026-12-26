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
package org.apache.seatunnel.connectors.seatunnel.clockodo;

/**
 * Lists the Clockodo read operations, native payload keys and paging limits.
 *
 * <p>Only the legacy surcharge route requires explicit resource selection.
 */
enum ClockodoResource {
    PROJECTS("projects", "/v4/projects", "data", 5000),
    ABSENCES("absences", "/v4/absences", "data", 0),
    CUSTOMERS("customers", "/v3/customers", "data", 5000),
    ENTRIES("entries", "/v2/entries", "entries", 1000),
    HOLIDAYS_CARRY("holidays_carry", "/v3/holidaysCarry", "data", 0),
    HOLIDAYS_QUOTA("holidays_quota", "/v2/holidaysQuota", "data", 0),
    LUMPSUM_SERVICES("lumpsum_services", "/v4/lumpSumServices", "data", 5000),
    NON_BUSINESS_DAYS("non_business_days", "/v2/nonbusinessDays", "data", 0),
    OVERTIME_CARRY("overtime_carry", "/v3/overtimeCarry", "data", 0),
    SERVICES("services", "/v4/services", "data", 5000),
    SURCHARGES("surcharges", "/v2/surchargeModels", "data", 0),
    TARGET_HOURS("target_hours", "/targethours", "targethours", 0),
    TEAMS("teams", "/v3/teams", "data", 1000),
    USER_REPORTS("user_reports", "/userreports", "userreports", 0),
    USERS("users", "/v3/users", "data", 1000),
    CUSTOMERS_PROJECTS("customers_projects", "/v2/users/{user}/access/customers-projects", null, 0),
    WORK_TIMES("work_times", "/v2/workTimes", "work_time_days", 0);

    final String name;
    final String path;
    final String array;
    final int pageCap;

    ClockodoResource(String name, String path, String array, int pageCap) {
        this.name = name;
        this.path = path;
        this.array = array;
        this.pageCap = pageCap;
    }

    boolean paged() {
        return pageCap > 0;
    }

    boolean perYear() {
        return this == NON_BUSINESS_DAYS || this == USER_REPORTS;
    }

    boolean perUser() {
        return this == CUSTOMERS_PROJECTS || this == WORK_TIMES;
    }

    Failure failure(String reason) {
        return new Failure(name, reason);
    }

    /**
     * Reports a Clockodo resource and a fixed local error category.
     *
     * <p>API keys, headers, response bodies, and user identifiers stay out of diagnostics.
     */
    static final class Failure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        Failure(String resource, String reason) {
            super("Clockodo " + resource + ": " + reason);
        }
    }
}
