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

package org.apache.seatunnel.connectors.seatunnel.closecom;

import java.util.Locale;

/**
 * Declares the current Close.com route, pagination and time contract for each resource.
 *
 * <p>Activity and task types keep independent selection even when they share an API resource.
 */
enum CloseComResource {
    USERS("user", 1000, 1000, Long.MAX_VALUE),
    LEAD_CUSTOM_FIELDS("custom_field/lead", 1000, 1000, Long.MAX_VALUE),
    CONTACT_CUSTOM_FIELDS("custom_field/contact", 1000, 1000, Long.MAX_VALUE),
    OPPORTUNITY_CUSTOM_FIELDS("custom_field/opportunity", 1000, 1000, Long.MAX_VALUE),
    ACTIVITY_CUSTOM_FIELDS("custom_field/activity", 1000, 1000, Long.MAX_VALUE),
    CONTACTS("contact", 100, 1000, 15000),
    LEAD_STATUSES("status/lead"),
    OPPORTUNITY_STATUSES("status/opportunity"),
    EMAIL_TEMPLATES("email_template", 100, 5000, 10000),
    EMAIL_SEQUENCES("sequence", 1000, 1000, 100000),
    DIALER("dialer", 100, 100, Long.MAX_VALUE),
    EMAIL_BULK_ACTIONS("bulk_action/email", 100, 1000, 10000),
    SEQUENCE_SUBSCRIPTION_BULK_ACTIONS("bulk_action/sequence_subscription", 100, 1000, 10000),
    DELETE_BULK_ACTIONS("bulk_action/delete", 100, 1000, 10000),
    EDIT_BULK_ACTIONS("bulk_action/edit", 100, 1000, 10000),
    INTEGRATION_LINKS("integration_link"),
    PIPELINES("pipeline"),
    SEND_AS("send_as"),
    CUSTOM_ACTIVITIES("custom_activity"),
    ROLES("role"),
    SMART_VIEWS("saved_search", 100, 600, 600),
    LEADS("lead", 200, 200, 250000, Window.UPDATED_LOCAL),
    OPPORTUNITIES("opportunity", 250, 250, 250000, Window.UPDATED_SERVER),
    EVENTS("event", 50, 50, 0, Window.UPDATED_CURSOR),
    CREATED_ACTIVITIES("activity/created", Window.CREATED),
    NOTE_ACTIVITIES("activity/note", Window.CREATED),
    EMAIL_THREAD_ACTIVITIES("activity/emailthread", Window.CREATED),
    EMAIL_ACTIVITIES("activity/email", Window.CREATED),
    SMS_ACTIVITIES("activity/sms", Window.CREATED),
    CALL_ACTIVITIES("activity/call", Window.CREATED),
    MEETING_ACTIVITIES("activity/meeting", Window.CREATED),
    LEAD_STATUS_CHANGE_ACTIVITIES("activity/status_change/lead", Window.CREATED),
    OPPORTUNITY_STATUS_CHANGE_ACTIVITIES("activity/status_change/opportunity", Window.CREATED),
    TASK_COMPLETED_ACTIVITIES("activity/task_completed", Window.CREATED),
    LEAD_TASKS(Window.CREATED, "lead"),
    INCOMING_EMAIL_TASKS(Window.CREATED, "incoming_email"),
    EMAIL_FOLLOWUP_TASKS(Window.CREATED, "email_followup"),
    MISSED_CALL_TASKS(Window.CREATED, "missed_call"),
    ANSWERED_DETACHED_CALL_TASKS(Window.CREATED, "answered_detached_call"),
    VOICEMAIL_TASKS(Window.CREATED, "voicemail"),
    OPPORTUNITY_DUE_TASKS(Window.CREATED, "opportunity_due"),
    INCOMING_SMS_TASKS(Window.CREATED, "incoming_sms"),
    GOOGLE_CONNECTED_ACCOUNTS("connected_account", "google"),
    CUSTOM_EMAIL_CONNECTED_ACCOUNTS("connected_account", "custom_email"),
    ZOOM_CONNECTED_ACCOUNTS("connected_account", "zoom");

    final String id = name().toLowerCase(Locale.ROOT);
    final String path;
    final Paging paging;
    final int defaultLimit;
    final int maxLimit;
    final long maxSkip;
    final Window window;
    final String type;

    CloseComResource(String path) {
        this(path, (String) null);
    }

    CloseComResource(String path, String type) {
        this(path, Paging.ONCE, 0, 0, 0, Window.NONE, type);
    }

    CloseComResource(String path, int defaultLimit, int maxLimit, long maxSkip) {
        this(path, defaultLimit, maxLimit, maxSkip, Window.NONE);
    }

    CloseComResource(String path, int defaultLimit, int maxLimit, long maxSkip, Window window) {
        this(
                path,
                window == Window.UPDATED_CURSOR ? Paging.CURSOR : Paging.OFFSET,
                defaultLimit,
                maxLimit,
                maxSkip,
                window,
                null);
    }

    CloseComResource(String path, Window window) {
        this(path, 100, 100, 250000, window);
    }

    CloseComResource(Window window, String type) {
        this("task", Paging.OFFSET, 1000, 1000, Long.MAX_VALUE, window, type);
    }

    CloseComResource(
            String path,
            Paging paging,
            int defaultLimit,
            int maxLimit,
            long maxSkip,
            Window window,
            String type) {
        this.path = "/api/v1/" + path + "/";
        this.paging = paging;
        this.defaultLimit = defaultLimit;
        this.maxLimit = maxLimit;
        this.maxSkip = maxSkip;
        this.window = window;
        this.type = type;
    }

    static CloseComResource of(String value) {
        for (CloseComResource resource : values()) {
            if (resource.id.equals(value)) {
                return resource;
            }
        }
        throw new IllegalArgumentException("Close.com source: resource must name a supported list");
    }

    /**
     * Selects the documented shape of the list continuation.
     *
     * <p>Only current Event Log responses admit opaque cursor tokens.
     */
    enum Paging {
        OFFSET,
        CURSOR,
        ONCE
    }

    /**
     * Distinguishes the timestamp projection and how its bounded read is sent and enforced.
     *
     * <p>Event Log applies date filters only to the initial request per the provider contract.
     */
    enum Window {
        NONE(null),
        CREATED("date_created"),
        UPDATED_LOCAL("date_updated"),
        UPDATED_SERVER("date_updated"),
        UPDATED_CURSOR("date_updated");

        final String field;

        Window(String field) {
            this.field = field;
        }

        boolean serverFilter(String cursor) {
            return this == CREATED
                    || this == UPDATED_SERVER
                    || this == UPDATED_CURSOR && cursor == null;
        }
    }
}
