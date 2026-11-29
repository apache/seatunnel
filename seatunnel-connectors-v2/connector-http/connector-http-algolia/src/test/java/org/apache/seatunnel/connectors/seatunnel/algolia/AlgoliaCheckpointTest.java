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
package org.apache.seatunnel.connectors.seatunnel.algolia;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Exercises real source restore and native page representation boundaries without provider access.
 *
 * <p>Existing cutoff, credential separation and terminal idempotence assertions remain independent.
 */
class AlgoliaCheckpointTest {
    @Test
    @SuppressWarnings("unchecked")
    void restoresEarlyCoordinatorStateWithoutPersistingCredentials() throws Exception {
        String origin = "https://pim.example.test";
        SourceSplitEnumerator.Context<AlgoliaSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        AlgoliaSource initial = source(origin, "fixture-token-before", "hitsPerPage=2");
        AlgoliaSplit early = initial.createEnumerator(context).snapshotState(1);
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                ObjectOutputStream serial = new ObjectOutputStream(bytes)) {
            serial.writeObject(early);
            serial.flush();
            String encoded = bytes.toString(StandardCharsets.ISO_8859_1);
            assertFalse(encoded.contains("fixture-token-before"));
            assertFalse(encoded.contains("hitsPerPage=2"));
        }

        AlgoliaSource rotated = source(origin, "fixture-token-after", "hitsPerPage=2");
        when(context.registeredReaders()).thenReturn(Collections.singleton(0));
        SourceSplitEnumerator<AlgoliaSplit, AlgoliaSplit> restored =
                rotated.restoreEnumerator(context, early);
        restored.addSplitsBack(Collections.emptyList(), 0);
        restored.run();
        ArgumentCaptor<AlgoliaSplit> assignment = ArgumentCaptor.forClass(AlgoliaSplit.class);
        verify(context).assignSplit(eq(0), assignment.capture());
        assertEquals(early.scope, assignment.getValue().scope);
        assertEquals(0, assignment.getValue().root.page);
        assertEquals(early.end, assignment.getValue().end);
        assertEquals(0, assignment.getValue().group);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        source("https://other.example.test", "fixture-token-after", "hitsPerPage=2")
                                .restoreEnumerator(context, early));
    }

    @Test
    @SuppressWarnings("unchecked")
    void restoresTerminalAndSignalsCompletionOnlyOnce() throws Exception {
        AlgoliaSource source = source("https://pim.example.test", "fixture-token", "hitsPerPage=2");
        SourceSplitEnumerator.Context<AlgoliaSplit> coordinator =
                mock(SourceSplitEnumerator.Context.class);
        AlgoliaSplit terminal = source.createEnumerator(coordinator).snapshotState(1);
        terminal.nextGroup();

        SourceReader.Context context = mock(SourceReader.Context.class);
        Collector<SeaTunnelRow> collector = mock(Collector.class);
        try (SourceReader<SeaTunnelRow, AlgoliaSplit> reader = source.createReader(context)) {
            reader.open();
            reader.addSplits(Collections.singletonList(terminal));
            reader.pollNext(collector);
            reader.pollNext(collector);
            assertEquals(1, reader.snapshotState(2).get(0).group);
            verify(context).signalNoMoreElement();
            verifyNoInteractions(collector);
        }
    }

    /**
     * Distinct escaped character units must retain page and identity-history equality semantics.
     *
     * <p>The actual page parser and cursor transition expose the old lossy UTF-8 fingerprint alias.
     */
    @Test
    void distinguishesEscapedPageContentAndPreviouslySeenIdentities() throws Exception {
        AlgoliaConfig config =
                new AlgoliaConfig(settings("https://pim.example.test", "fixture", "hitsPerPage=1"));
        ObjectMapper json = new ObjectMapper();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        try (AlgoliaHttpTransport transport = new AlgoliaHttpTransport(config)) {
            String prefix =
                    "{\"items\":[{\"name\":\"stable\",\"updatedAt\":\"2026-11-27T00:00:00Z\",\"extra\":\"";
            String suffix = "\"}],\"nbPages\":1,\"page\":0}";
            AlgoliaPage left =
                    AlgoliaPage.read(
                            config,
                            AlgoliaResource.INDICES,
                            null,
                            new AlgoliaSplit.Cursor(),
                            json.readTree(prefix + "\\uD800" + suffix),
                            transport,
                            deadline);
            AlgoliaPage right =
                    AlgoliaPage.read(
                            config,
                            AlgoliaResource.INDICES,
                            null,
                            new AlgoliaSplit.Cursor(),
                            json.readTree(prefix + "\\uD801" + suffix),
                            transport,
                            deadline);
            assertNotEquals(left.rows.get(0).record, right.rows.get(0).record);
            assertNotEquals(left.digest, right.digest);

            AlgoliaSplit.Cursor cursor = new AlgoliaSplit.Cursor();
            AlgoliaPage first =
                    AlgoliaPage.read(
                            config,
                            AlgoliaResource.INDEXES_QUERY,
                            "index",
                            cursor,
                            json.readTree(
                                    "{\"hits\":[{\"objectID\":\"\\uD800\"}],\"nbPages\":2,\"hitsPerPage\":1,\"nbHits\":2,\"page\":0}"),
                            transport,
                            deadline);
            cursor.advance(AlgoliaResource.INDEXES_QUERY, first);
            AlgoliaPage second =
                    AlgoliaPage.read(
                            config,
                            AlgoliaResource.INDEXES_QUERY,
                            "index",
                            cursor,
                            json.readTree(
                                    "{\"hits\":[{\"objectID\":\"\\uD801\"}],\"nbPages\":2,\"hitsPerPage\":1,\"nbHits\":2,\"page\":1}"),
                            transport,
                            deadline);
            assertEquals(1, second.rows.size());
            assertNotEquals(first.rows.get(0).id, second.rows.get(0).id);
            assertNotEquals(first.keysDigest, second.keysDigest);
        }
    }

    /**
     * Configuration scope distinguishes forms that the native request writer transmits differently.
     *
     * <p>This is an actual source restore rejection, not a copied digest algorithm or provider
     * claim.
     */
    @Test
    @SuppressWarnings("unchecked")
    void rejectsChangedExactCharacterQueryScope() throws Exception {
        String left = "query=" + (char) 0xD800 + "&hitsPerPage=1";
        String right = "query=" + (char) 0xD801 + "&hitsPerPage=1";
        ObjectMapper json = new ObjectMapper();
        assertFalse(
                Arrays.equals(
                        json.writeValueAsBytes(json.createObjectNode().put("params", left)),
                        json.writeValueAsBytes(json.createObjectNode().put("params", right))));
        SourceSplitEnumerator.Context<AlgoliaSplit> coordinator =
                mock(SourceSplitEnumerator.Context.class);
        AlgoliaSplit saved =
                source("https://pim.example.test", "fixture", left)
                        .createEnumerator(coordinator)
                        .snapshotState(1);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        source("https://pim.example.test", "fixture", right)
                                .restoreEnumerator(coordinator, saved));
    }

    private static AlgoliaSource source(String origin, String token, String query) {
        return new AlgoliaSource(settings(origin, token, query));
    }

    private static ReadonlyConfig settings(String origin, String token, String query) {
        return ReadonlyConfig.fromMap(
                Map.of(
                        "base_url",
                        origin,
                        "application_id",
                        "EXAMPLE",
                        "token",
                        token,
                        "start_date",
                        "2020-01-01T00:00:00Z",
                        "search_query",
                        query,
                        "resources",
                        Collections.singletonList("indices")));
    }
}
