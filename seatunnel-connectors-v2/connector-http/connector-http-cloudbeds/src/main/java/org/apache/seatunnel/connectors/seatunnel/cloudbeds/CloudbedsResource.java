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
package org.apache.seatunnel.connectors.seatunnel.cloudbeds;

import okhttp3.HttpUrl;

/**
 * Native Cloudbeds resource routes and row identities.
 *
 * <p>Only the Accounting route is a POST, and its documented operation searches posted data.
 */
enum CloudbedsResource {
    GUESTS("guests", "/api/v1.2/getGuestList", "guestID"),
    HOTELS("hotels", "/api/v1.2/getHotels", "propertyID"),
    ROOMS("rooms", "/api/v1.2/getRoomBlocks", "propertyID"),
    RESERVATIONS("reservations", "/api/v1.2/getReservations", "reservationID"),
    PACKAGES("packages", "/api/v1.2/getItems", "itemID"),
    TRANSACTIONS("transactions", "/accounting/v1.0/transactions", "id");

    /**
     * Selects only the pagination fields documented for the resource.
     *
     * <p>Guest cursor mode is opt-in because the provider enables it per property.
     */
    enum Pagination {
        NUMBERED,
        CURSOR,
        COMPLETE
    }

    final String id;
    final String identity;
    private final String path;

    CloudbedsResource(String id, String path, String identity) {
        this.id = id;
        this.path = path;
        this.identity = identity;
    }

    static CloudbedsResource from(String name) {
        for (CloudbedsResource resource : values()) {
            if (resource.id.equals(name)) {
                return resource;
            }
        }
        throw CloudbedsConfig.invalid("resources", "unknown resource");
    }

    Pagination pagination(CloudbedsConfig config) {
        if (this == PACKAGES) {
            return Pagination.COMPLETE;
        }
        if (this == TRANSACTIONS || this == GUESTS && config.guestCursor) {
            return Pagination.CURSOR;
        }
        return Pagination.NUMBERED;
    }

    HttpUrl target(HttpUrl origin, CloudbedsConfig config, CloudbedsSplit state) {
        HttpUrl.Builder url = origin.newBuilder().encodedPath(path);
        if (this == TRANSACTIONS) {
            return url.build();
        }
        String property = state.property(config);
        if (property != null) {
            url.addQueryParameter(
                    this == GUESTS || this == HOTELS ? "propertyIDs" : "propertyID", property);
        }
        if (this == ROOMS) {
            url.addQueryParameter("startDate", config.blockStart.toString())
                    .addQueryParameter("endDate", config.blockEnd.toString());
        }
        if (this != PACKAGES) {
            url.addQueryParameter("pageSize", Integer.toString(config.pageSize));
            if (pagination(config) == Pagination.CURSOR) {
                url.addQueryParameter("pageToken", state.token == null ? "start" : state.token);
            } else {
                url.addQueryParameter("pageNumber", Integer.toString(state.page));
            }
        }
        return url.build();
    }

    CloudbedsReadException failure(String reason) {
        return new CloudbedsReadException(id, reason);
    }
}
