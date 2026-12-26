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

package org.apache.seatunnel.connectors.seatunnel.google.drive;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.google.drive.GoogleDriveErrors.failure;

/** Strict, bounded parsing of Drive v3 metadata responses. */
final class GoogleDriveJson {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int MAX_TOKEN_LENGTH = 4096;
    private static final int MAX_MIME_LENGTH = 255;
    private static final int MAX_NAME_LENGTH = 4096;

    private GoogleDriveJson() {}

    static void validateRoot(byte[] body, String expectedFolderId) throws IOException {
        JsonNode root = object(body, "root folder metadata");
        rejectError(root, "root folder metadata");
        JsonNode id = root.get("id");
        if (id == null || !id.isTextual() || !expectedFolderId.equals(id.textValue())) {
            throw failure("root folder metadata has an unexpected or missing id");
        }
        JsonNode mimeType = root.get("mimeType");
        if (mimeType == null || !mimeType.isTextual()) {
            throw failure("root folder metadata is missing mimeType");
        }
        if (!GoogleDriveConfig.FOLDER_MIME_TYPE.equals(mimeType.textValue())) {
            throw failure("folder_id does not reference a folder");
        }
        JsonNode trashed = root.get("trashed");
        if (trashed == null || !trashed.isBoolean()) {
            throw failure("root folder metadata is missing trashed state");
        }
        if (trashed.booleanValue()) {
            throw failure("root folder is trashed");
        }
        JsonNode driveId = root.get("driveId");
        if (driveId != null && !driveId.isNull()) {
            if (!driveId.isTextual()) {
                throw failure("root folder metadata has an invalid driveId");
            }
            if (!driveId.textValue().isEmpty()) {
                throw failure("Shared Drives are not supported; folder_id must be in My Drive");
            }
        }
    }

    static DrivePage parsePage(byte[] body) throws IOException {
        JsonNode root = object(body, "folder listing response");
        rejectError(root, "folder listing response");
        JsonNode incomplete = root.get("incompleteSearch");
        if (incomplete != null && !incomplete.isNull()) {
            if (!incomplete.isBoolean()) {
                throw failure("folder listing has an invalid incompleteSearch field");
            }
            if (incomplete.booleanValue()) {
                throw failure("folder listing search was incomplete");
            }
        }
        String nextPageToken = null;
        JsonNode token = root.get("nextPageToken");
        if (token != null && !token.isNull()) {
            if (!token.isTextual() || token.textValue().length() > MAX_TOKEN_LENGTH) {
                throw failure("folder listing has an invalid nextPageToken");
            }
            if (!token.textValue().isEmpty()) {
                nextPageToken = token.textValue();
            }
        }
        JsonNode files = root.get("files");
        List<DriveItem> items = new ArrayList<>();
        if (files != null && !files.isNull()) {
            if (!files.isArray()) {
                throw failure("folder listing files must be an array");
            }
            for (JsonNode file : files) {
                items.add(parseItem(file));
            }
        }
        return new DrivePage(items, nextPageToken);
    }

    private static DriveItem parseItem(JsonNode node) throws IOException {
        if (node == null || !node.isObject()) {
            throw failure("folder listing contains an invalid file entry");
        }
        rejectError(node, "file entry");
        String id = requiredId(node, "id");
        String name = text(node, "name", MAX_NAME_LENGTH, true);
        String mimeType = text(node, "mimeType", MAX_MIME_LENGTH, false);
        String modifiedTime = text(node, "modifiedTime", MAX_NAME_LENGTH, false);
        Long size = size(node.get("size"));
        boolean canDownload = canDownload(node.get("capabilities"));
        return new DriveItem(id, name, mimeType, modifiedTime, size, canDownload);
    }

    private static String requiredId(JsonNode node, String field) throws IOException {
        JsonNode value = node.get(field);
        if (value == null
                || !value.isTextual()
                || !value.textValue().matches("[A-Za-z0-9_-]{1,256}")) {
            throw failure("file entry has an invalid " + field);
        }
        return value.textValue();
    }

    private static String text(JsonNode node, String field, int maxLength, boolean allowEmpty)
            throws IOException {
        JsonNode value = node.get(field);
        if (value == null
                || !value.isTextual()
                || value.textValue().length() > maxLength
                || (!allowEmpty && value.textValue().isEmpty())) {
            throw failure("file entry has an invalid " + field);
        }
        return value.textValue();
    }

    private static Long size(JsonNode value) throws IOException {
        if (value == null || value.isNull()) {
            return null;
        }
        long parsed;
        if (value.isTextual()) {
            String text = value.textValue();
            if (!text.matches("[0-9]{1,19}")) {
                throw failure("file entry has an invalid size");
            }
            try {
                parsed = Long.parseLong(text);
            } catch (NumberFormatException e) {
                throw failure("file entry has an invalid size");
            }
        } else if (value.isIntegralNumber() && value.canConvertToLong()) {
            parsed = value.longValue();
        } else {
            throw failure("file entry has an invalid size");
        }
        if (parsed < 0) {
            throw failure("file entry has a negative size");
        }
        return parsed;
    }

    private static boolean canDownload(JsonNode capabilities) throws IOException {
        if (capabilities == null || capabilities.isNull()) {
            return false;
        }
        if (!capabilities.isObject()) {
            throw failure("file entry has invalid capabilities");
        }
        JsonNode canDownload = capabilities.get("canDownload");
        if (canDownload == null || canDownload.isNull()) {
            return false;
        }
        if (!canDownload.isBoolean()) {
            throw failure("file entry has invalid capabilities.canDownload");
        }
        return canDownload.booleanValue();
    }

    private static JsonNode object(byte[] body, String description) throws IOException {
        if (body == null || body.length == 0) {
            throw failure(description + " is empty");
        }
        final JsonNode node;
        try {
            node = JSON.readTree(body);
        } catch (IOException | RuntimeException e) {
            throw failure(description + " is not valid JSON");
        }
        if (node == null || !node.isObject()) {
            throw failure(description + " must be a JSON object");
        }
        return node;
    }

    private static void rejectError(JsonNode root, String description) throws IOException {
        if (root.has("error")) {
            throw failure(description + " returned an error");
        }
    }

    static final class DrivePage {
        final List<DriveItem> items;
        final String nextPageToken;

        DrivePage(List<DriveItem> items, String nextPageToken) {
            this.items = Collections.unmodifiableList(items);
            this.nextPageToken = nextPageToken;
        }
    }

    static final class DriveItem {
        final String id;
        final String name;
        final String mimeType;
        final String modifiedTime;
        final Long size;
        final boolean canDownload;

        DriveItem(
                String id,
                String name,
                String mimeType,
                String modifiedTime,
                Long size,
                boolean canDownload) {
            this.id = id;
            this.name = name;
            this.mimeType = mimeType;
            this.modifiedTime = modifiedTime;
            this.size = size;
            this.canDownload = canDownload;
        }

        boolean isFolder() {
            return GoogleDriveConfig.FOLDER_MIME_TYPE.equals(mimeType);
        }

        boolean isShortcut() {
            return GoogleDriveConfig.SHORTCUT_MIME_TYPE.equals(mimeType);
        }
    }
}
