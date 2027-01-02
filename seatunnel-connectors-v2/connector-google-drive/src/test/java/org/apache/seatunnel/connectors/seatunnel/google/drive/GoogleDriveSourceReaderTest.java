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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.source.SingleSplitReaderContext;
import org.apache.seatunnel.connectors.seatunnel.google.drive.GoogleDriveHttpTransport.Response;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** Reader-level offline tests driven by a scripted Drive HTTP boundary. */
class GoogleDriveSourceReaderTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String FOLDER = GoogleDriveConfig.FOLDER_MIME_TYPE;
    private static final byte[] PDF_BYTES =
            "%PDF-1.4 original manual".getBytes(StandardCharsets.UTF_8);
    private static final byte[] EXPORT_BYTES =
            "%PDF-1.4 exported doc".getBytes(StandardCharsets.UTF_8);

    @Test
    void metadataModeEmitsTwoDistinctFilesAndZeroContentRequests() throws Exception {
        ScriptedTransport transport = new ScriptedTransport(metadataScript());
        RecordingContext context = new RecordingContext();
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), context, transport)) {
            reader.open();
            reader.internalPollNext(collector(rows));
        }

        Assertions.assertEquals(2, rows.size());
        Assertions.assertEquals("file-pdf", rows.get(0).getField(0));
        Assertions.assertEquals("root-folder", rows.get(0).getField(1));
        Assertions.assertEquals("Manual.pdf", rows.get(0).getField(2));
        Assertions.assertEquals("application/pdf", rows.get(0).getField(3));
        Assertions.assertEquals("2024-01-02T03:04:05.000Z", rows.get(0).getField(4));
        Assertions.assertEquals(24L, rows.get(0).getField(5));
        Assertions.assertNull(rows.get(0).getField(6));
        Assertions.assertNull(rows.get(0).getField(7));

        Assertions.assertEquals("file-doc", rows.get(1).getField(0));
        Assertions.assertEquals("sub-folder", rows.get(1).getField(1));
        Assertions.assertEquals("Manual.pdf", rows.get(1).getField(2));
        Assertions.assertEquals("application/vnd.google-apps.document", rows.get(1).getField(3));
        Assertions.assertNull(rows.get(1).getField(5));
        Assertions.assertNull(rows.get(1).getField(6));
        Assertions.assertNull(rows.get(1).getField(7));
        Assertions.assertNotEquals(rows.get(0).getField(0), rows.get(1).getField(0));
        Assertions.assertTrue(context.noMoreElement);

        Assertions.assertEquals(5, transport.requests.size());
        Assertions.assertTrue(transport.requests.get(0).contains("/drive/v3/files/root-folder?"));
        Assertions.assertTrue(transport.requests.get(1).contains("q="));
        Assertions.assertFalse(transport.requests.get(1).contains("pageToken="));
        Assertions.assertTrue(transport.requests.get(2).contains("pageToken=token-2"));
        Assertions.assertTrue(transport.requests.get(3).contains("pageToken=token-3"));
        Assertions.assertTrue(transport.requests.get(4).contains("sub-folder"));
        for (String request : transport.requests) {
            Assertions.assertFalse(request.contains("alt=media"));
            Assertions.assertFalse(request.contains("/export"));
        }
    }

    @Test
    void contentModeDownloadsOnePdfAndExportsOneGoogleDoc() throws Exception {
        ScriptedTransport transport = new ScriptedTransport(contentScript());
        RecordingContext context = new RecordingContext();
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (GoogleDriveSourceReader reader =
                reader(config(true, 1_000_000, 2), context, transport)) {
            reader.open();
            reader.internalPollNext(collector(rows));
        }

        Assertions.assertEquals(2, rows.size());
        Assertions.assertArrayEquals(PDF_BYTES, (byte[]) rows.get(0).getField(7));
        Assertions.assertEquals("application/pdf", rows.get(0).getField(6));
        Assertions.assertEquals("application/pdf", rows.get(0).getField(3));

        Assertions.assertEquals("file-doc", rows.get(1).getField(0));
        Assertions.assertEquals("application/vnd.google-apps.document", rows.get(1).getField(3));
        Assertions.assertEquals("application/pdf", rows.get(1).getField(6));
        Assertions.assertArrayEquals(EXPORT_BYTES, (byte[]) rows.get(1).getField(7));

        List<String> downloads = matching(transport.requests, "alt=media");
        List<String> exports = matching(transport.requests, "/export");
        Assertions.assertEquals(1, downloads.size());
        Assertions.assertTrue(downloads.get(0).contains("/drive/v3/files/file-pdf?alt=media"));
        Assertions.assertEquals(1, exports.size());
        Assertions.assertTrue(exports.get(0).contains("/drive/v3/files/file-doc/export?"));
        Assertions.assertTrue(exports.get(0).contains("mimeType=application%2Fpdf"));
    }

    @Test
    void capsExportsAtDriveTenMegabyteLimit() throws Exception {
        ScriptedTransport transport = new ScriptedTransport(contentScript());
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (GoogleDriveSourceReader reader =
                reader(config(true, 20_000_000, 2), new RecordingContext(), transport)) {
            reader.open();
            reader.internalPollNext(collector(rows));
        }
        int downloadIndex = indexOf(transport.requests, "alt=media");
        int exportIndex = indexOf(transport.requests, "/export");
        Assertions.assertEquals(20_000_000L, transport.limits.get(downloadIndex));
        Assertions.assertEquals(10_000_000L, transport.limits.get(exportIndex));
    }

    @Test
    void retriesMidDownloadDisconnectAndDiscardsPartialBytes() throws Exception {
        Deque<Object> script =
                new ArrayDeque<>(
                        Arrays.asList(
                                ok(rootMetadata()),
                                ok(page("token-2", pdf(), subfolder())),
                                new IOException("connection reset mid download"),
                                ok(PDF_BYTES),
                                ok(page("token-3")),
                                ok(page(null, shortcut())),
                                ok(page(null, doc())),
                                ok(EXPORT_BYTES)));
        ScriptedTransport transport = new ScriptedTransport(script);
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (GoogleDriveSourceReader reader =
                reader(config(true, 1_000_000, 2), new RecordingContext(), transport)) {
            reader.open();
            reader.internalPollNext(collector(rows));
        }
        Assertions.assertEquals(2, rows.size());
        Assertions.assertArrayEquals(PDF_BYTES, (byte[]) rows.get(0).getField(7));
        Assertions.assertEquals(2, matching(transport.requests, "alt=media").size());
    }

    @Test
    void failsAfterExhaustingTransportRetriesOnFile() throws Exception {
        Deque<Object> script =
                new ArrayDeque<>(
                        Arrays.asList(
                                ok(rootMetadata()),
                                ok(page(null, pdf())),
                                new IOException("disconnect 1"),
                                new IOException("disconnect 2"),
                                new IOException("disconnect 3"),
                                new IOException("disconnect 4")));
        ScriptedTransport transport = new ScriptedTransport(script);
        RecordingContext context = new RecordingContext();
        List<SeaTunnelRow> rows = new ArrayList<>();
        GoogleDriveSourceReader reader = reader(config(true, 1_000_000, 2), context, transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> reader.internalPollNext(collector(rows)));
            Assertions.assertTrue(error.getMessage().contains("failed after 3 retries"));
            Assertions.assertTrue(rows.isEmpty());
            Assertions.assertFalse(context.noMoreElement);
            Assertions.assertEquals(4, matching(transport.requests, "alt=media").size());
        } finally {
            reader.close();
        }
    }

    @Test
    void failsAfterExhaustingTransientHttpRetriesOnListingPage() throws Exception {
        Deque<Object> script =
                new ArrayDeque<>(
                        Arrays.asList(
                                ok(rootMetadata()),
                                new Response(503, new byte[0], null),
                                new Response(503, new byte[0], null),
                                new Response(503, new byte[0], null),
                                new Response(503, new byte[0], null)));
        ScriptedTransport transport = new ScriptedTransport(script);
        GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(error.getMessage().contains("failed after 3 retries (HTTP 503)"));
            Assertions.assertEquals(5, transport.requests.size());
            Assertions.assertTrue(transport.requests.get(1).equals(transport.requests.get(4)));
        } finally {
            reader.close();
        }
    }

    @Test
    void retriesRateLimit403AndRepeatsSamePage() throws Exception {
        byte[] rateLimited =
                "{\"error\":{\"code\":403,\"errors\":[{\"reason\":\"rateLimitExceeded\"}]}}"
                        .getBytes(StandardCharsets.UTF_8);
        Deque<Object> script =
                new ArrayDeque<>(
                        Arrays.asList(
                                ok(rootMetadata()),
                                new Response(403, rateLimited, "0"),
                                ok(page(null, pdf()))));
        ScriptedTransport transport = new ScriptedTransport(script);
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), transport)) {
            reader.open();
            reader.internalPollNext(collector(rows));
        }
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals(3, transport.requests.size());
        Assertions.assertEquals(transport.requests.get(1), transport.requests.get(2));
    }

    @Test
    void retries429WithRetryAfterAndRejectsRetryAfterOverSixtySeconds() throws Exception {
        Deque<Object> okScript =
                new ArrayDeque<>(
                        Arrays.asList(
                                ok(rootMetadata()),
                                new Response(429, new byte[0], "0"),
                                ok(page(null))));
        ScriptedTransport retryTransport = new ScriptedTransport(okScript);
        try (GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), retryTransport)) {
            reader.open();
            reader.internalPollNext(collector(new ArrayList<>()));
        }
        Assertions.assertEquals(3, retryTransport.requests.size());
        Assertions.assertEquals(retryTransport.requests.get(1), retryTransport.requests.get(2));

        ScriptedTransport bounded =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(rootMetadata()), new Response(429, new byte[0], "61"))));
        try (GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), bounded)) {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(error.getMessage().contains("Retry-After exceeds 60 seconds"));
            Assertions.assertEquals(2, bounded.requests.size());
        }
    }

    @Test
    void failsOnRepeatedNextPageTokenWithinFolder() throws Exception {
        ScriptedTransport transport =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(rootMetadata()), ok(page("loop")), ok(page("loop")))));
        GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(
                    error.getMessage().contains("repeated nextPageToken while listing folder"));
            Assertions.assertEquals(3, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void failsWithoutRetryOnInvalidPageToken() throws Exception {
        byte[] invalidToken =
                "{\"error\":{\"code\":400,\"message\":\"Invalid page token\"}}"
                        .getBytes(StandardCharsets.UTF_8);
        ScriptedTransport transport =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(rootMetadata()),
                                        new Response(400, invalidToken, null))));
        GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(error.getMessage().contains("invalid request or page token"));
            Assertions.assertEquals(2, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void rejectsMoreQueuedFoldersThanRemainingPages() throws Exception {
        Deque<Object> script = new ArrayDeque<>();
        script.add(ok(rootMetadata()));
        for (int pageIndex = 0; pageIndex < 10; pageIndex++) {
            ObjectNode[] children = new ObjectNode[1000];
            for (int i = 0; i < children.length; i++) {
                children[i] = folder("folder-" + pageIndex + "-" + i, "child");
            }
            script.add(ok(page("page-" + pageIndex, children)));
        }
        ScriptedTransport transport = new ScriptedTransport(script);
        try (GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 1000), new RecordingContext(), transport)) {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> reader.pollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(error.getMessage().contains("pending folders"));
            Assertions.assertEquals(11, transport.requests.size());
        }
    }

    @Test
    void failsAfterTenThousandListingPages() throws Exception {
        Deque<Object> script = new ArrayDeque<>();
        script.add(ok(rootMetadata()));
        for (int i = 0; i < GoogleDriveConfig.MAX_LISTING_PAGES; i++) {
            script.add(ok(page("token-" + (i + 1))));
        }
        ScriptedTransport transport = new ScriptedTransport(script);
        GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 100), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(error.getMessage().contains("exceeded 10000 pages"));
            Assertions.assertEquals(
                    1 + GoogleDriveConfig.MAX_LISTING_PAGES, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void failsWithoutRetryOnRootPermissionError() throws Exception {
        byte[] permission =
                "{\"error\":{\"code\":403,\"errors\":[{\"reason\":\"insufficientFilePermissions\"}]}}"
                        .getBytes(StandardCharsets.UTF_8);
        ScriptedTransport transport =
                new ScriptedTransport(
                        new ArrayDeque<>(Arrays.asList(new Response(403, permission, null))));
        GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(error.getMessage().contains("permission denied (HTTP 403)"));
            Assertions.assertEquals(1, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void failsOnPermissionLossMidScan() throws Exception {
        byte[] permission =
                "{\"error\":{\"code\":403,\"errors\":[{\"reason\":\"forbidden\"}]}}"
                        .getBytes(StandardCharsets.UTF_8);
        ScriptedTransport transport =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(rootMetadata()),
                                        ok(page("token-2")),
                                        new Response(403, permission, null))));
        GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(error.getMessage().contains("permission denied (HTTP 403)"));
            Assertions.assertEquals(3, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void rejectsKnownFileSizeBeforeDownloadRequest() throws Exception {
        ScriptedTransport transport =
                new ScriptedTransport(
                        new ArrayDeque<>(Arrays.asList(ok(rootMetadata()), ok(page(null, pdf())))));
        List<SeaTunnelRow> rows = new ArrayList<>();
        GoogleDriveSourceReader reader =
                reader(config(true, 10, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> reader.internalPollNext(collector(rows)));
            Assertions.assertTrue(error.getMessage().contains("exceeds max_file_size_bytes"));
            Assertions.assertTrue(rows.isEmpty());
            Assertions.assertEquals(2, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void rejectsStreamThatExceedsLimitWhileReading() throws Exception {
        ObjectNode noSizeFile = pdf();
        noSizeFile.remove("size");
        Deque<Object> script =
                new ArrayDeque<>(
                        Arrays.asList(
                                ok(rootMetadata()),
                                ok(page(null, noSizeFile)),
                                new GoogleDriveHttpTransport.SizeLimitException()));
        ScriptedTransport transport = new ScriptedTransport(script);
        List<SeaTunnelRow> rows = new ArrayList<>();
        GoogleDriveSourceReader reader =
                reader(config(true, 10, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> reader.internalPollNext(collector(rows)));
            Assertions.assertTrue(error.getMessage().contains("exceeds max_file_size_bytes"));
            Assertions.assertTrue(rows.isEmpty());
            Assertions.assertEquals(3, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void rejectsFileWithoutDownloadCapability() throws Exception {
        ObjectNode notDownloadable = pdf();
        ((ObjectNode) notDownloadable.get("capabilities")).put("canDownload", false);
        ScriptedTransport transport =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(rootMetadata()), ok(page(null, notDownloadable)))));
        List<SeaTunnelRow> rows = new ArrayList<>();
        GoogleDriveSourceReader reader =
                reader(config(true, 1_000_000, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> reader.internalPollNext(collector(rows)));
            Assertions.assertTrue(error.getMessage().contains("capabilities.canDownload is false"));
            Assertions.assertTrue(rows.isEmpty());
            Assertions.assertEquals(2, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void rejectsUnsupportedGoogleWorkspaceMimeType() throws Exception {
        ObjectNode form =
                file(
                        "file-form",
                        "Survey",
                        "application/vnd.google-apps.form",
                        "2024-01-02T03:04:05.000Z",
                        null,
                        true);
        ScriptedTransport transport =
                new ScriptedTransport(
                        new ArrayDeque<>(Arrays.asList(ok(rootMetadata()), ok(page(null, form)))));
        GoogleDriveSourceReader reader =
                reader(config(true, 1_000_000, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(error.getMessage().contains("unsupported Google Workspace"));
            Assertions.assertEquals(2, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void restartsFailedScanFromRootAndAllowsReplay() throws Exception {
        byte[] permission =
                "{\"error\":{\"code\":403,\"errors\":[{\"reason\":\"forbidden\"}]}}"
                        .getBytes(StandardCharsets.UTF_8);
        ScriptedTransport failing =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(rootMetadata()),
                                        ok(page("token-2", pdf(), subfolder())),
                                        new Response(403, permission, null))));
        List<SeaTunnelRow> firstRows = new ArrayList<>();
        try (GoogleDriveSourceReader first =
                reader(config(false, 1_000_000, 2), new RecordingContext(), failing)) {
            first.open();
            Assertions.assertThrows(
                    IOException.class, () -> first.internalPollNext(collector(firstRows)));
        }
        Assertions.assertEquals(1, firstRows.size());
        Assertions.assertEquals("file-pdf", firstRows.get(0).getField(0));

        ScriptedTransport restarted = new ScriptedTransport(metadataScript());
        List<SeaTunnelRow> secondRows = new ArrayList<>();
        try (GoogleDriveSourceReader second =
                reader(config(false, 1_000_000, 2), new RecordingContext(), restarted)) {
            second.open();
            second.internalPollNext(collector(secondRows));
        }
        Assertions.assertEquals(2, secondRows.size());
        Assertions.assertEquals(firstRows.get(0).getField(0), secondRows.get(0).getField(0));
        Assertions.assertFalse(restarted.requests.get(0).contains("pageToken="));
        Assertions.assertFalse(restarted.requests.get(1).contains("pageToken="));
    }

    @Test
    void validatesRootIsAccessibleUntrashedFolderOutsideSharedDrives() throws Exception {
        ScriptedTransport trashed =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(rootMetadata("root-folder", FOLDER, true, null)))));
        assertRootFailure(trashed, "trashed");

        ScriptedTransport notFolder =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(
                                                rootMetadata(
                                                        "root-folder",
                                                        "application/pdf",
                                                        false,
                                                        null)))));
        assertRootFailure(notFolder, "does not reference a folder");

        ScriptedTransport sharedDrive =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(
                                                rootMetadata(
                                                        "root-folder",
                                                        FOLDER,
                                                        false,
                                                        "shared-1")))));
        assertRootFailure(sharedDrive, "Shared Drives are not supported");

        ScriptedTransport notFound =
                new ScriptedTransport(
                        new ArrayDeque<>(Arrays.asList(new Response(404, new byte[0], null))));
        assertRootFailure(notFound, "not found or not accessible (HTTP 404)");
    }

    @Test
    void failsOnIncompleteSearchResponse() throws Exception {
        ObjectNode page = (ObjectNode) JSON.readTree(page(null));
        page.put("incompleteSearch", true);
        ScriptedTransport transport =
                new ScriptedTransport(
                        new ArrayDeque<>(Arrays.asList(ok(rootMetadata()), ok(json(page)))));
        GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(error.getMessage().contains("incomplete"));
            Assertions.assertEquals(2, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    @Test
    void refreshesTokenOnceAfterUnauthorizedAndRetriesSamePage() throws Exception {
        Deque<Object> script =
                new ArrayDeque<>(
                        Arrays.asList(
                                new Response(401, new byte[0], null),
                                ok(rootMetadata()),
                                ok(page(null))));
        ScriptedTransport transport = new ScriptedTransport(script);
        RecorderTokens tokens = new RecorderTokens();
        try (GoogleDriveSourceReader reader =
                new GoogleDriveSourceReader(
                        config(false, 1_000_000, 2), new RecordingContext(), transport, tokens)) {
            reader.open();
            reader.internalPollNext(collector(new ArrayList<>()));
        }
        Assertions.assertEquals(1, tokens.forced);
        Assertions.assertEquals(3, transport.requests.size());
        Assertions.assertEquals("initial-token", transport.tokens.get(0));
        Assertions.assertEquals("refreshed-token", transport.tokens.get(1));
        Assertions.assertEquals("refreshed-token", transport.tokens.get(2));
    }

    @Test
    void skipsShortcutsAndDoesNotTraverseCycle() throws Exception {
        ObjectNode backToRoot = folder("root-folder", "Root again");
        ScriptedTransport transport =
                new ScriptedTransport(
                        new ArrayDeque<>(
                                Arrays.asList(
                                        ok(rootMetadata()),
                                        ok(page(null, shortcut(), subfolder())),
                                        ok(page(null, backToRoot, doc())))));
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), transport)) {
            reader.open();
            reader.internalPollNext(collector(rows));
        }
        Assertions.assertEquals(1, rows.size());
        Assertions.assertEquals("file-doc", rows.get(0).getField(0));
        Assertions.assertEquals(3, transport.requests.size());
    }

    @Test
    void retriesRateLimitedErrorBodyLargerThanFileLimit() throws Exception {
        byte[] fileBytes = new byte[24];
        for (int i = 0; i < fileBytes.length; i++) {
            fileBytes[i] = (byte) ('a' + i);
        }
        StringBuilder padding = new StringBuilder();
        for (int i = 0; i < 200; i++) {
            padding.append('x');
        }
        byte[] errorBody =
                ("{\"error\":{\"code\":429,\"message\":\"" + padding + "\"}}")
                        .getBytes(StandardCharsets.UTF_8);
        Assertions.assertTrue(errorBody.length > 24);
        AtomicInteger downloadHits = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/drive/v3/files",
                exchange -> {
                    try {
                        String path = exchange.getRequestURI().getPath();
                        if (path.endsWith("/root-folder")) {
                            respond(exchange, 200, rootMetadata(), null);
                        } else if ("/drive/v3/files".equals(path)) {
                            respond(exchange, 200, page(null, pdf()), null);
                        } else if (path.endsWith("/file-pdf")) {
                            if (downloadHits.incrementAndGet() == 1) {
                                respond(exchange, 429, errorBody, "0");
                            } else {
                                respond(exchange, 200, fileBytes, null);
                            }
                        } else {
                            respond(exchange, 404, new byte[0], null);
                        }
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (GoogleDriveHttpTransport transport = new GoogleDriveHttpTransport();
                GoogleDriveSourceReader reader =
                        new GoogleDriveSourceReader(
                                config(true, 24, 2, origin),
                                new RecordingContext(),
                                transport,
                                new FixedTokens())) {
            reader.open();
            reader.internalPollNext(collector(rows));
        } finally {
            server.stop(0);
        }
        Assertions.assertEquals(2, downloadHits.get());
        Assertions.assertEquals(1, rows.size());
        Assertions.assertArrayEquals(fileBytes, (byte[]) rows.get(0).getField(7));
    }

    @Test
    void deliversMaximumContentWithDeclaredLength() throws Exception {
        verifyContentBoundary(false, 20_000_000, 20_000_000);
    }

    @Test
    void deliversMaximumChunkedContent() throws Exception {
        verifyContentBoundary(true, 20_000_000, 20_000_000);
    }

    @Test
    void rejectsChunkedOverflowWithoutRetryOrPartialRow() throws Exception {
        verifyContentBoundary(true, 100_000, 100_001);
    }

    private void verifyContentBoundary(boolean chunked, int limit, int length) throws Exception {
        AtomicInteger hits = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/drive/v3/files",
                exchange -> {
                    try {
                        String path = exchange.getRequestURI().getPath();
                        if (path.endsWith("/root-folder")) {
                            respond(exchange, 200, rootMetadata(), null);
                        } else if ("/drive/v3/files".equals(path)) {
                            // A stale listing must not bypass the streaming limit.
                            respond(exchange, 200, page(null, pdf().put("size", limit)), null);
                        } else if (path.endsWith("/file-pdf")) {
                            hits.incrementAndGet();
                            exchange.sendResponseHeaders(200, chunked ? 0 : length);
                            try (OutputStream output = exchange.getResponseBody()) {
                                byte[] block = new byte[8192];
                                for (int offset = 0; offset < length; offset += block.length) {
                                    Arrays.fill(block, (byte) (offset / block.length));
                                    output.write(block, 0, Math.min(block.length, length - offset));
                                }
                            }
                        } else {
                            respond(exchange, 404, new byte[0], null);
                        }
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (GoogleDriveSourceReader reader =
                new GoogleDriveSourceReader(
                        config(true, limit, 2, origin),
                        new RecordingContext(),
                        new GoogleDriveHttpTransport(),
                        new FixedTokens())) {
            reader.open();
            if (length > limit) {
                IOException error =
                        Assertions.assertThrows(
                                IOException.class, () -> reader.pollNext(collector(rows)));
                Assertions.assertTrue(error.getMessage().contains("exceeds max_file_size_bytes"));
                Assertions.assertTrue(rows.isEmpty());
            } else {
                reader.pollNext(collector(rows));
                Assertions.assertEquals(1, rows.size());
                try (ObjectOutputStream out =
                        new ObjectOutputStream(OutputStream.nullOutputStream())) {
                    out.writeObject(rows.get(0));
                }
                byte[] content = (byte[]) rows.get(0).getField(7);
                Assertions.assertEquals(length, content.length);
                for (int i = 0; i < length; i++) {
                    if (content[i] != (byte) (i / 8192)) {
                        Assertions.fail("Unexpected content at offset " + i);
                    }
                }
            }
            Assertions.assertEquals(1, hits.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void honorsOversizedRetryAfterWhenRateLimitErrorBodyIsTruncated() throws Exception {
        AtomicInteger downloadHits = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/drive/v3/files",
                exchange -> {
                    try {
                        String path = exchange.getRequestURI().getPath();
                        if (path.endsWith("/root-folder")) {
                            respond(exchange, 200, rootMetadata(), null);
                        } else if ("/drive/v3/files".equals(path)) {
                            respond(exchange, 200, page(null, pdf()), null);
                        } else if (path.endsWith("/file-pdf")) {
                            downloadHits.incrementAndGet();
                            exchange.getResponseHeaders().set("Retry-After", "61");
                            exchange.getResponseHeaders().set("Content-Type", "application/json");
                            exchange.sendResponseHeaders(429, 100);
                            try (OutputStream output = exchange.getResponseBody()) {
                                output.write("{\"error\":".getBytes(StandardCharsets.UTF_8));
                                output.flush();
                            }
                        } else {
                            respond(exchange, 404, new byte[0], null);
                        }
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        String origin = "http://127.0.0.1:" + server.getAddress().getPort();
        List<SeaTunnelRow> rows = new ArrayList<>();
        try (GoogleDriveHttpTransport transport = new GoogleDriveHttpTransport();
                GoogleDriveSourceReader reader =
                        new GoogleDriveSourceReader(
                                config(true, 24, 2, origin),
                                new RecordingContext(),
                                transport,
                                new FixedTokens())) {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class, () -> reader.internalPollNext(collector(rows)));
            Assertions.assertTrue(error.getMessage().contains("Retry-After exceeds 60 seconds"));
            Assertions.assertEquals(1, downloadHits.get());
            Assertions.assertTrue(rows.isEmpty());
        } finally {
            server.stop(0);
        }
    }

    private static void respond(HttpExchange exchange, int status, byte[] body, String retryAfter)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        if (retryAfter != null) {
            exchange.getResponseHeaders().set("Retry-After", retryAfter);
        }
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(body);
        }
    }

    private void assertRootFailure(ScriptedTransport transport, String expected) throws Exception {
        GoogleDriveSourceReader reader =
                reader(config(false, 1_000_000, 2), new RecordingContext(), transport);
        try {
            reader.open();
            IOException error =
                    Assertions.assertThrows(
                            IOException.class,
                            () -> reader.internalPollNext(collector(new ArrayList<>())));
            Assertions.assertTrue(
                    error.getMessage().contains(expected),
                    "expected message containing '"
                            + expected
                            + "' but was: "
                            + error.getMessage());
            Assertions.assertEquals(1, transport.requests.size());
        } finally {
            reader.close();
        }
    }

    private static GoogleDriveSourceReader reader(
            GoogleDriveConfig config,
            SingleSplitReaderContext context,
            ScriptedTransport transport) {
        return new GoogleDriveSourceReader(config, context, transport, new FixedTokens());
    }

    static GoogleDriveConfig config(boolean includeContent, int maxFileSize, int pageSize) {
        return config(includeContent, maxFileSize, pageSize, "http://fixture.test:8080");
    }

    static GoogleDriveConfig config(
            boolean includeContent, int maxFileSize, int pageSize, String endpoint) {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("folder_id", "root-folder");
        options.put("include_content", includeContent);
        options.put("max_file_size_bytes", maxFileSize);
        options.put("page_size", pageSize);
        options.put("api_endpoint", endpoint);
        return new GoogleDriveConfig(ReadonlyConfig.fromMap(options));
    }

    private static Deque<Object> metadataScript() {
        return new ArrayDeque<>(
                Arrays.asList(
                        ok(rootMetadata()),
                        ok(page("token-2", pdf(), subfolder())),
                        ok(page("token-3")),
                        ok(page(null, shortcut())),
                        ok(page(null, doc()))));
    }

    private static Deque<Object> contentScript() {
        return new ArrayDeque<>(
                Arrays.asList(
                        ok(rootMetadata()),
                        ok(page("token-2", pdf(), subfolder())),
                        ok(PDF_BYTES),
                        ok(page("token-3")),
                        ok(page(null, shortcut())),
                        ok(page(null, doc())),
                        ok(EXPORT_BYTES)));
    }

    private static Response ok(byte[] body) {
        return new Response(200, body, null);
    }

    private static byte[] rootMetadata() {
        return rootMetadata("root-folder", FOLDER, false, null);
    }

    private static byte[] rootMetadata(
            String id, String mimeType, boolean trashed, String driveId) {
        ObjectNode root = JSON.createObjectNode();
        root.put("id", id);
        root.put("name", "Root");
        root.put("mimeType", mimeType);
        root.put("trashed", trashed);
        if (driveId == null) {
            root.putNull("driveId");
        } else {
            root.put("driveId", driveId);
        }
        return json(root);
    }

    private static byte[] page(String nextPageToken, ObjectNode... files) {
        ObjectNode page = JSON.createObjectNode();
        for (ObjectNode file : files) {
            page.withArray("files").add(file);
        }
        if (nextPageToken == null) {
            page.remove("nextPageToken");
        } else {
            page.put("nextPageToken", nextPageToken);
        }
        return json(page);
    }

    private static byte[] json(ObjectNode node) {
        return node.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static ObjectNode pdf() {
        return file(
                "file-pdf", "Manual.pdf", "application/pdf", "2024-01-02T03:04:05.000Z", 24L, true);
    }

    private static ObjectNode subfolder() {
        return file("sub-folder", "Archive", FOLDER, "2024-01-01T00:00:00.000Z", null, false);
    }

    private static ObjectNode folder(String id, String name) {
        return file(id, name, FOLDER, "2024-01-01T00:00:00.000Z", null, false);
    }

    private static ObjectNode doc() {
        return file(
                "file-doc",
                "Manual.pdf",
                "application/vnd.google-apps.document",
                "2024-01-03T03:04:05.000Z",
                null,
                true);
    }

    private static ObjectNode shortcut() {
        return file(
                "shortcut-1",
                "Outside link",
                GoogleDriveConfig.SHORTCUT_MIME_TYPE,
                "2024-01-01T00:00:00.000Z",
                null,
                false);
    }

    private static ObjectNode file(
            String id,
            String name,
            String mimeType,
            String modifiedTime,
            Long size,
            boolean canDownload) {
        ObjectNode node = JSON.createObjectNode();
        node.put("id", id);
        node.put("name", name);
        node.put("mimeType", mimeType);
        node.put("modifiedTime", modifiedTime);
        if (size != null) {
            node.put("size", String.valueOf(size));
        }
        node.putObject("capabilities").put("canDownload", canDownload);
        return node;
    }

    private static List<String> matching(List<String> requests, String fragment) {
        List<String> result = new ArrayList<>();
        for (String request : requests) {
            if (request.contains(fragment)) {
                result.add(request);
            }
        }
        return result;
    }

    private static int indexOf(List<String> requests, String fragment) {
        for (int i = 0; i < requests.size(); i++) {
            if (requests.get(i).contains(fragment)) {
                return i;
            }
        }
        throw new AssertionError("no request containing " + fragment);
    }

    private static Collector<SeaTunnelRow> collector(List<SeaTunnelRow> rows) {
        return new Collector<SeaTunnelRow>() {
            @Override
            public void collect(SeaTunnelRow record) {
                rows.add(record);
            }

            @Override
            public Object getCheckpointLock() {
                return rows;
            }
        };
    }

    private static final class FixedTokens implements GoogleDriveTokenProvider {
        @Override
        public String accessToken(boolean force) {
            return "fixture-token";
        }
    }

    private static final class RecorderTokens implements GoogleDriveTokenProvider {
        int forced;

        @Override
        public String accessToken(boolean force) {
            if (force) {
                forced++;
                return "refreshed-token";
            }
            return forced == 0 ? "initial-token" : "refreshed-token";
        }
    }

    private static final class RecordingContext extends SingleSplitReaderContext {
        boolean noMoreElement;

        RecordingContext() {
            super(null);
        }

        @Override
        public void signalNoMoreElement() {
            noMoreElement = true;
        }
    }

    private static final class ScriptedTransport extends GoogleDriveHttpTransport {
        private final Deque<Object> script;
        final List<String> requests = new ArrayList<>();
        final List<String> tokens = new ArrayList<>();
        final List<Long> limits = new ArrayList<>();

        ScriptedTransport(Deque<Object> script) {
            this.script = script;
        }

        @Override
        Response get(String url, String token, long maxBytes) throws IOException {
            requests.add(url);
            tokens.add(token);
            limits.add(maxBytes);
            Object next = script.poll();
            if (next == null) {
                throw new AssertionError("unexpected Drive request: " + url);
            }
            if (next instanceof IOException) {
                throw (IOException) next;
            }
            return (Response) next;
        }
    }
}
