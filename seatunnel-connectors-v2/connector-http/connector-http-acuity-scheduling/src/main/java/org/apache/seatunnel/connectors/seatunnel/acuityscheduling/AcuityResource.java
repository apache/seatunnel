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

package org.apache.seatunnel.connectors.seatunnel.acuityscheduling;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * Defines the seven fixed API paths and their dated/full-list query shapes. Provider IDs are
 * retained; id-less client identities describe rendered content rather than an email-address
 * entity.
 */
enum AcuityResource {
    APPOINTMENTS("appointments", true),
    CALENDARS("calendars", false),
    CLIENTS("clients", false),
    APPOINTMENT_TYPES("appointment-types", false),
    BLOCKS("blocks", true),
    LABELS("labels", false),
    FORMS("forms", false);

    final String name;
    final boolean dated;

    AcuityResource(String name, boolean dated) {
        this.name = name;
        this.dated = dated;
    }

    static AcuityResource parse(String value) {
        if (value != null) {
            for (AcuityResource resource : values()) {
                if (resource.name.equals(value.toLowerCase(Locale.ROOT))) {
                    return resource;
                }
            }
        }
        throw AcuityConfig.invalid("resources contains an unsupported name");
    }

    String request(AcuityProgress.Window window, AcuityConfig config) {
        String path = "/api/v1/" + name;
        if (!dated) {
            return path;
        }
        StringBuilder target =
                new StringBuilder(path)
                        .append("?max=")
                        .append(config.dateLimit)
                        .append("&minDate=")
                        .append(window.start)
                        .append("&maxDate=")
                        .append(window.end);
        if (this == APPOINTMENTS) {
            target.append("&showall=true");
        }
        if (config.calendarId != null) {
            target.append("&calendarID=").append(config.calendarId);
        }
        return target.toString();
    }

    /**
     * Preserves provider IDs. Id-less clients use content identity because different profiles may
     * share an email; the synthetic fingerprint changes when their rendered content changes.
     */
    String identity(JsonNode object, String rendered) throws IOException {
        if (!object.isObject()) {
            throw failure("expected a response array of JSON objects");
        }
        JsonNode id = object.get("id");
        if (id != null
                && (id.isIntegralNumber() || (id.isTextual() && !id.textValue().trim().isEmpty()))
                && id.asText().length() <= 512) {
            return id.asText();
        }
        if (this == CLIENTS && (id == null || id.isNull())) {
            return "row:"
                    + Base64.getUrlEncoder()
                            .withoutPadding()
                            .encodeToString(responseDigest(Collections.singletonList(rendered)));
        }
        throw failure("missing or invalid provider record ID");
    }

    IOException failure(String reason) {
        return new IOException("Acuity Scheduling source " + name + ": " + reason);
    }

    /**
     * Frames every rendered object by count and UTF-16 length, then hashes exact char units.
     * Charset encoders may replace unpaired surrogates, so they cannot verify distinct accepted
     * contents.
     */
    static byte[] responseDigest(List<String> records) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            updateLength(digest, records.size());
            for (String record : records) {
                updateLength(digest, record.length());
                for (int i = 0; i < record.length(); i++) {
                    char unit = record.charAt(i);
                    digest.update((byte) (unit >>> 8));
                    digest.update((byte) unit);
                }
            }
            return digest.digest();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static void updateLength(MessageDigest digest, int value) {
        digest.update((byte) (value >>> 24));
        digest.update((byte) (value >>> 16));
        digest.update((byte) (value >>> 8));
        digest.update((byte) value);
    }
}
