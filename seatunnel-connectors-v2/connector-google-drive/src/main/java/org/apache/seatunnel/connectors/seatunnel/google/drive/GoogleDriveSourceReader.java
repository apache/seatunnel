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

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.AbstractSingleSplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.google.drive.GoogleDriveHttpTransport.Response;
import org.apache.seatunnel.connectors.seatunnel.google.drive.GoogleDriveJson.DriveItem;
import org.apache.seatunnel.connectors.seatunnel.google.drive.GoogleDriveJson.DrivePage;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.apache.seatunnel.connectors.seatunnel.google.drive.GoogleDriveErrors.failure;

/**
 * Single-split reader that traverses one My Drive folder tree in bounded breadth-first batches, or
 * buffers and emits each file's content one file at a time when {@code include_content} is enabled.
 * Scan progress is intentionally not checkpointed: a failed scan restarts from the root and rows
 * may replay, so sinks should upsert by {@code file_id}.
 */
final class GoogleDriveSourceReader extends AbstractSingleSplitReader<SeaTunnelRow> {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String ROOT_FIELDS = "id,name,mimeType,trashed,driveId";
    private static final String LIST_FIELDS =
            "nextPageToken,incompleteSearch,files(id,name,mimeType,modifiedTime,size,capabilities(canDownload))";

    private final GoogleDriveConfig config;
    private final SingleSplitReaderContext context;
    private final Object cancellation = new Object();

    private GoogleDriveHttpTransport transport;
    private GoogleDriveTokenProvider tokens;
    private volatile boolean closed;

    public GoogleDriveSourceReader(GoogleDriveConfig config, SingleSplitReaderContext context) {
        this(config, context, null, null);
    }

    GoogleDriveSourceReader(
            GoogleDriveConfig config,
            SingleSplitReaderContext context,
            GoogleDriveHttpTransport transport,
            GoogleDriveTokenProvider tokens) {
        this.config = config;
        this.context = context;
        this.transport = transport;
        this.tokens = tokens;
    }

    @Override
    public void open() throws IOException {
        synchronized (cancellation) {
            if (closed) {
                throw failure("reader is closed");
            }
        }
        if (transport == null) {
            transport = new GoogleDriveHttpTransport();
        }
        if (tokens == null) {
            try {
                tokens = GoogleDriveAuth.load(config);
            } catch (IOException | RuntimeException e) {
                closeQuietly();
                if (e instanceof IOException
                        && e.getMessage() != null
                        && e.getMessage().startsWith("GoogleDrive:")) {
                    throw (IOException) e;
                }
                throw failure("cannot initialize Google Drive authentication");
            }
        }
    }

    @Override
    public void internalPollNext(Collector<SeaTunnelRow> output) throws Exception {
        validateRoot();
        Deque<String> pendingFolders = new ArrayDeque<>();
        Set<String> visitedFolders = new HashSet<>();
        visitedFolders.add(config.getFolderId());
        pendingFolders.add(config.getFolderId());
        int listingPages = 0;
        while (!pendingFolders.isEmpty()) {
            String folderId = pendingFolders.poll();
            String pageToken = null;
            Set<String> requestedTokens = new HashSet<>();
            while (true) {
                checkActive();
                if (pageToken != null && !requestedTokens.add(pageToken)) {
                    throw failure("repeated nextPageToken while listing folder " + folderId);
                }
                if (listingPages >= GoogleDriveConfig.MAX_LISTING_PAGES) {
                    throw failure(
                            "folder listing exceeded "
                                    + GoogleDriveConfig.MAX_LISTING_PAGES
                                    + " pages");
                }
                Response response =
                        get(
                                "listing of folder " + folderId,
                                listUrl(folderId, pageToken),
                                GoogleDriveConfig.MAX_JSON_RESPONSE_BYTES,
                                "folder listing response exceeds size limit");
                listingPages++;
                DrivePage page = GoogleDriveJson.parsePage(response.body);
                for (DriveItem item : page.items) {
                    checkActive();
                    if (item.isShortcut()) {
                        continue;
                    }
                    if (item.isFolder()) {
                        if (visitedFolders.add(item.id)) {
                            // Every queued folder needs at least one more listing page.
                            // Stop before a wide tree can retain millions of unreachable IDs.
                            if (listingPages + pendingFolders.size()
                                    >= GoogleDriveConfig.MAX_LISTING_PAGES) {
                                throw failure(
                                        "pending folders would exceed the listing page limit");
                            }
                            pendingFolders.add(item.id);
                        }
                        continue;
                    }
                    String contentMimeType = null;
                    byte[] content = null;
                    if (config.isIncludeContent()) {
                        Content downloaded = downloadContent(item);
                        contentMimeType = downloaded.mimeType;
                        content = downloaded.bytes;
                    }
                    checkActive();
                    output.collect(
                            new SeaTunnelRow(
                                    new Object[] {
                                        item.id,
                                        folderId,
                                        item.name,
                                        item.mimeType,
                                        item.modifiedTime,
                                        item.size,
                                        contentMimeType,
                                        content
                                    }));
                }
                if (page.nextPageToken == null) {
                    break;
                }
                pageToken = page.nextPageToken;
            }
        }
        checkActive();
        context.signalNoMoreElement();
    }

    private void validateRoot() throws IOException {
        Response response =
                get(
                        "root folder validation",
                        rootUrl(),
                        GoogleDriveConfig.MAX_JSON_RESPONSE_BYTES,
                        "root folder metadata exceeds size limit");
        GoogleDriveJson.validateRoot(response.body, config.getFolderId());
    }

    private Content downloadContent(DriveItem file) throws IOException {
        if (!file.canDownload) {
            throw failure(
                    "file "
                            + file.id
                            + " cannot be downloaded (capabilities.canDownload is false)");
        }
        if (isExportable(file.mimeType)) {
            long limit =
                    Math.min(
                            config.getMaxFileSizeBytes(),
                            GoogleDriveConfig.DRIVE_EXPORT_LIMIT_BYTES);
            Response response =
                    get(
                            "export of file " + file.id,
                            exportUrl(file.id),
                            limit,
                            "file "
                                    + file.id
                                    + " export exceeds max_file_size_bytes or Drive's 10 MB export"
                                    + " limit");
            return new Content(GoogleDriveConfig.PDF_MIME_TYPE, response.body);
        }
        if (file.mimeType.startsWith(GoogleDriveConfig.GOOGLE_APPS_PREFIX)) {
            throw failure(
                    "file "
                            + file.id
                            + " has unsupported Google Workspace MIME type for content export: "
                            + file.mimeType);
        }
        if (file.size != null && file.size > config.getMaxFileSizeBytes()) {
            throw failure("file " + file.id + " exceeds max_file_size_bytes before download");
        }
        Response response =
                get(
                        "download of file " + file.id,
                        downloadUrl(file.id),
                        config.getMaxFileSizeBytes(),
                        "file " + file.id + " exceeds max_file_size_bytes while streaming");
        return new Content(file.mimeType, response.body);
    }

    private static boolean isExportable(String mimeType) {
        return GoogleDriveConfig.DOCUMENT_MIME_TYPE.equals(mimeType)
                || GoogleDriveConfig.SPREADSHEET_MIME_TYPE.equals(mimeType)
                || GoogleDriveConfig.PRESENTATION_MIME_TYPE.equals(mimeType);
    }

    /**
     * Fetches one URL, retrying the same request up to {@link GoogleDriveConfig#MAX_RETRIES} times
     * for transport failures, timeouts, HTTP 429, rate-limit 403 responses and 5xx responses.
     */
    private Response get(String operation, String url, long maxBytes, String sizeFailure)
            throws IOException {
        int retries = 0;
        boolean refreshed = false;
        while (true) {
            checkActive();
            String token = tokens.accessToken(false);
            Response response;
            try {
                response = transport.get(url, token, maxBytes);
            } catch (GoogleDriveHttpTransport.SizeLimitException e) {
                throw failure(sizeFailure);
            } catch (IOException e) {
                checkActive();
                if (retries >= GoogleDriveConfig.MAX_RETRIES) {
                    throw failure(
                            operation
                                    + " failed after "
                                    + GoogleDriveConfig.MAX_RETRIES
                                    + " retries");
                }
                awaitRetry(retries++, null);
                continue;
            }
            if (response.status == 200) {
                return response;
            }
            if (response.status == 401 && !refreshed) {
                tokens.accessToken(true);
                refreshed = true;
                continue;
            }
            if (isTransient(response)) {
                if (retries >= GoogleDriveConfig.MAX_RETRIES) {
                    throw failure(
                            operation
                                    + " failed after "
                                    + GoogleDriveConfig.MAX_RETRIES
                                    + " retries (HTTP "
                                    + response.status
                                    + ")");
                }
                awaitRetry(retries++, response.retryAfter);
                continue;
            }
            throw failure(errorMessage(operation, response.status));
        }
    }

    private String errorMessage(String operation, int status) {
        if (status == 400) {
            return operation + " failed: invalid request or page token (HTTP 400)";
        }
        if (status == 401) {
            return operation + " failed: authentication rejected (HTTP 401)";
        }
        if (status == 403) {
            return operation + " failed: permission denied (HTTP 403)";
        }
        if (status == 404) {
            return operation + " failed: not found or not accessible (HTTP 404)";
        }
        return operation + " failed with HTTP " + status;
    }

    private static boolean isTransient(Response response) {
        if (response.status == 429 || response.status == 408) {
            return true;
        }
        if (response.status == 403) {
            return isRateLimit403(response.body);
        }
        return response.status >= 500 && response.status <= 599;
    }

    private static boolean isRateLimit403(byte[] body) {
        try {
            JsonNode root = JSON.readTree(body);
            JsonNode error = root == null ? null : root.get("error");
            if (error == null || !error.isObject()) {
                return false;
            }
            if (isRateLimitReason(error.get("status"))) {
                return true;
            }
            for (String arrayName : new String[] {"errors", "details"}) {
                JsonNode array = error.get(arrayName);
                if (array != null && array.isArray()) {
                    for (JsonNode entry : array) {
                        if (entry != null && isRateLimitReason(entry.get("reason"))) {
                            return true;
                        }
                    }
                }
            }
            return false;
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }

    private static boolean isRateLimitReason(JsonNode node) {
        if (node == null || !node.isTextual()) {
            return false;
        }
        String reason = node.textValue().toLowerCase(Locale.ROOT).replace("_", "").replace("-", "");
        return reason.contains("ratelimit")
                || "dailylimitexceeded".equals(reason)
                || "quotexceeded".equals(reason)
                || "resourceexhausted".equals(reason);
    }

    private void awaitRetry(int attempt, String retryAfter) throws IOException {
        final long delayMillis;
        if (retryAfter != null) {
            delayMillis = retryAfterMillis(retryAfter, System.currentTimeMillis());
        } else {
            long base =
                    Math.min(
                            GoogleDriveConfig.RETRY_MAX_DELAY_MILLIS,
                            GoogleDriveConfig.RETRY_BASE_DELAY_MILLIS << Math.min(attempt, 5));
            delayMillis = ThreadLocalRandom.current().nextLong(Math.max(1L, base / 2), base + 1);
        }
        if (delayMillis > 0) {
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delayMillis);
            synchronized (cancellation) {
                while (!closed) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        break;
                    }
                    try {
                        TimeUnit.NANOSECONDS.timedWait(cancellation, remaining);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw failure("retry wait interrupted");
                    }
                }
                if (closed) {
                    throw failure("request cancelled");
                }
            }
        }
        checkActive();
    }

    static long retryAfterMillis(String value, long nowMillis) throws IOException {
        String trimmed = value.trim();
        try {
            if (trimmed.matches("[0-9]+")) {
                long seconds = Long.parseLong(trimmed);
                if (seconds > GoogleDriveConfig.MAX_RETRY_AFTER_MILLIS / 1000L) {
                    throw failure("Retry-After exceeds 60 seconds");
                }
                return seconds * 1000L;
            }
            long target =
                    ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME)
                            .toInstant()
                            .toEpochMilli();
            long delay = Math.max(0L, target - nowMillis);
            if (delay > GoogleDriveConfig.MAX_RETRY_AFTER_MILLIS) {
                throw failure("Retry-After exceeds 60 seconds");
            }
            return delay;
        } catch (NumberFormatException | ArithmeticException | DateTimeParseException e) {
            throw failure("invalid Retry-After header");
        }
    }

    private String rootUrl() {
        return config.getEndpoint()
                + "/drive/v3/files/"
                + encode(config.getFolderId())
                + "?fields="
                + encode(ROOT_FIELDS)
                + "&supportsAllDrives=false";
    }

    private String listUrl(String folderId, String pageToken) {
        StringBuilder url = new StringBuilder(config.getEndpoint());
        url.append("/drive/v3/files?q=")
                .append(encode("'" + folderId + "' in parents and trashed = false"))
                .append("&pageSize=")
                .append(config.getPageSize())
                .append("&fields=")
                .append(encode(LIST_FIELDS))
                .append("&supportsAllDrives=false");
        if (pageToken != null) {
            url.append("&pageToken=").append(encode(pageToken));
        }
        return url.toString();
    }

    private String downloadUrl(String fileId) {
        return config.getEndpoint()
                + "/drive/v3/files/"
                + encode(fileId)
                + "?alt=media&supportsAllDrives=false";
    }

    private String exportUrl(String fileId) {
        return config.getEndpoint()
                + "/drive/v3/files/"
                + encode(fileId)
                + "/export?mimeType="
                + encode(GoogleDriveConfig.PDF_MIME_TYPE);
    }

    private static String encode(String value) {
        try {
            return URLEncoder.encode(value, "UTF-8").replace("+", "%20");
        } catch (UnsupportedEncodingException e) {
            throw new IllegalStateException(e);
        }
    }

    private void checkActive() throws IOException {
        if (closed || Thread.currentThread().isInterrupted()) {
            throw failure("request cancelled");
        }
    }

    @Override
    public void close() throws IOException {
        synchronized (cancellation) {
            closed = true;
            cancellation.notifyAll();
        }
        closeQuietly();
    }

    private void closeQuietly() {
        GoogleDriveHttpTransport current = transport;
        if (current != null) {
            try {
                current.close();
            } catch (IOException ignored) {
                // Best-effort cleanup; the original failure or cancellation wins.
            }
        }
    }

    private static final class Content {
        final String mimeType;
        final byte[] bytes;

        Content(String mimeType, byte[] bytes) {
            this.mimeType = mimeType;
            this.bytes = bytes;
        }
    }
}
