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

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.PrimitiveByteArrayType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;

import java.io.Serializable;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Locale;

/** Validated, serializable-friendly view of the Google Drive source configuration. */
final class GoogleDriveConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    static final String DEFAULT_ENDPOINT = "https://www.googleapis.com";
    static final String DRIVE_READONLY_SCOPE = "https://www.googleapis.com/auth/drive.readonly";
    static final String FOLDER_MIME_TYPE = "application/vnd.google-apps.folder";
    static final String SHORTCUT_MIME_TYPE = "application/vnd.google-apps.shortcut";
    static final String GOOGLE_APPS_PREFIX = "application/vnd.google-apps.";
    static final String DOCUMENT_MIME_TYPE = "application/vnd.google-apps.document";
    static final String SPREADSHEET_MIME_TYPE = "application/vnd.google-apps.spreadsheet";
    static final String PRESENTATION_MIME_TYPE = "application/vnd.google-apps.presentation";
    static final String PDF_MIME_TYPE = "application/pdf";

    static final int DEFAULT_MAX_FILE_SIZE_BYTES = 10_000_000;
    // Content is a single BYTES field. Leave heap for queued rows and engine serialization.
    static final int MAX_CONTENT_BYTES = 20_000_000;
    static final int DEFAULT_PAGE_SIZE = 100;
    static final long DRIVE_EXPORT_LIMIT_BYTES = 10_000_000L;
    static final int MAX_LISTING_PAGES = 10_000;
    static final int MAX_RETRIES = 3;
    static final long MAX_RETRY_AFTER_MILLIS = 60_000L;
    static final int MAX_JSON_RESPONSE_BYTES = 16 * 1024 * 1024;
    static final int REQUEST_TIMEOUT_MILLIS = 30_000;
    static final long RETRY_BASE_DELAY_MILLIS = 250L;
    static final long RETRY_MAX_DELAY_MILLIS = 8_000L;

    private final String folderId;
    private final boolean includeContent;
    private final long maxFileSizeBytes;
    private final int pageSize;
    private final String endpoint;
    private final CatalogTable table;

    GoogleDriveConfig(ReadonlyConfig config) {
        folderId = folderId(config.get(GoogleDriveSourceOptions.FOLDER_ID));
        includeContent = Boolean.TRUE.equals(config.get(GoogleDriveSourceOptions.INCLUDE_CONTENT));
        Integer maxSize = config.get(GoogleDriveSourceOptions.MAX_FILE_SIZE_BYTES);
        maxFileSizeBytes =
                rangeInt(
                        maxSize == null ? DEFAULT_MAX_FILE_SIZE_BYTES : maxSize,
                        1,
                        MAX_CONTENT_BYTES,
                        "max_file_size_bytes");
        Integer size = config.get(GoogleDriveSourceOptions.PAGE_SIZE);
        pageSize = rangeInt(size == null ? DEFAULT_PAGE_SIZE : size, 1, 1000, "page_size");
        String configuredEndpoint =
                config.getOptional(GoogleDriveSourceOptions.API_ENDPOINT).orElse(null);
        endpoint = endpoint(configuredEndpoint);
        table = buildTable();
    }

    String getFolderId() {
        return folderId;
    }

    boolean isIncludeContent() {
        return includeContent;
    }

    long getMaxFileSizeBytes() {
        return maxFileSizeBytes;
    }

    int getPageSize() {
        return pageSize;
    }

    String getEndpoint() {
        return endpoint;
    }

    boolean isDefaultEndpoint() {
        return DEFAULT_ENDPOINT.equals(endpoint);
    }

    CatalogTable getTable() {
        return table;
    }

    private static String folderId(String value) {
        require(
                value != null && value.matches("[A-Za-z0-9_-]{1,256}"),
                "folder_id must be a Google Drive folder ID made of letters, digits, '_' or '-'");
        return value;
    }

    private static String endpoint(String value) {
        if (value == null) {
            return DEFAULT_ENDPOINT;
        }
        require(!value.trim().isEmpty(), "api_endpoint must not be blank");
        try {
            URI uri = URI.create(value.trim());
            String scheme =
                    uri.getScheme() == null ? null : uri.getScheme().toLowerCase(Locale.ROOT);
            String host = uri.getHost() == null ? null : uri.getHost().toLowerCase(Locale.ROOT);
            require(
                    ("http".equals(scheme) || "https".equals(scheme))
                            && host != null
                            && uri.getUserInfo() == null
                            && uri.getQuery() == null
                            && uri.getFragment() == null
                            && (uri.getPath() == null
                                    || uri.getPath().isEmpty()
                                    || "/".equals(uri.getPath())),
                    "api_endpoint must be an http(s) origin without credentials, path, query or"
                            + " fragment");
            String origin =
                    scheme + "://" + host + (uri.getPort() == -1 ? "" : ":" + uri.getPort());
            if (DEFAULT_ENDPOINT.equals(origin)) {
                return DEFAULT_ENDPOINT;
            }
            require(
                    !isGoogleHost(host),
                    "api_endpoint must be https://www.googleapis.com or a non-Google mock fixture"
                            + " origin");
            return origin;
        } catch (IllegalArgumentException e) {
            if (e.getMessage() != null && e.getMessage().startsWith("GoogleDrive ")) {
                throw e;
            }
            throw new IllegalArgumentException(
                    "GoogleDrive api_endpoint must be an http(s) origin without credentials, path,"
                            + " query or fragment");
        }
    }

    private static boolean isGoogleHost(String host) {
        return "googleapis.com".equals(host)
                || host.endsWith(".googleapis.com")
                || "google.com".equals(host)
                || host.endsWith(".google.com");
    }

    private static int rangeInt(int value, int min, int max, String option) {
        require(value >= min && value <= max, option + " is outside its supported bounds");
        return value;
    }

    private static CatalogTable buildTable() {
        String[] names =
                new String[] {
                    "file_id",
                    "parent_id",
                    "name",
                    "mime_type",
                    "modified_time",
                    "size_bytes",
                    "content_mime_type",
                    "content"
                };
        SeaTunnelDataType<?>[] types =
                new SeaTunnelDataType<?>[] {
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.STRING_TYPE,
                    BasicType.LONG_TYPE,
                    BasicType.STRING_TYPE,
                    PrimitiveByteArrayType.INSTANCE
                };
        TableSchema.Builder schema = TableSchema.builder();
        for (int i = 0; i < names.length; i++) {
            schema.column(PhysicalColumn.of(names[i], types[i], 0, true, null, null));
        }
        schema.primaryKey(new PrimaryKey("file_id", Collections.singletonList("file_id")));
        return CatalogTable.of(
                TableIdentifier.of("GoogleDrive", "default", null, "files"),
                schema.build(),
                new HashMap<>(),
                new ArrayList<>(),
                "Google Drive folder file inventory");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException("GoogleDrive " + message);
        }
    }
}
