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
package org.apache.seatunnel.connectors.seatunnel.akeneo;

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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Protects coordinator scope, terminal restoration and lossless page identity.
 *
 * <p>Native source/page entry points exercise checkpoint contracts without provider authorization
 * claims.
 */
class AkeneoCheckpointTest {
    @Test
    @SuppressWarnings("unchecked")
    void restoresEarlyCoordinatorStateWithoutPersistingCredentials() throws Exception {
        String origin = "https://pim.example.test";
        SourceSplitEnumerator.Context<AkeneoSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        AkeneoSource initial = source(origin, "fixture-secret-before", "fixture-password-before");
        AkeneoSplit early = initial.createEnumerator(context).snapshotState(1);
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                ObjectOutputStream serial = new ObjectOutputStream(bytes)) {
            serial.writeObject(early);
            serial.flush();
            String encoded = bytes.toString(StandardCharsets.ISO_8859_1);
            assertFalse(encoded.contains("fixture-secret-before"));
            assertFalse(encoded.contains("fixture-password-before"));
            assertFalse(encoded.contains("fixture-user-id"));
        }

        AkeneoSource rotated = source(origin, "fixture-secret-after", "fixture-password-after");
        when(context.registeredReaders()).thenReturn(Collections.singleton(0));
        SourceSplitEnumerator<AkeneoSplit, AkeneoSplit> restored =
                rotated.restoreEnumerator(context, early);
        restored.addSplitsBack(Collections.emptyList(), 0);
        restored.run();
        ArgumentCaptor<AkeneoSplit> assignment = ArgumentCaptor.forClass(AkeneoSplit.class);
        verify(context).assignSplit(eq(0), assignment.capture());
        assertEquals(early.scope, assignment.getValue().scope);
        assertEquals(1, assignment.getValue().root.number);
        assertEquals(0, assignment.getValue().group);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        source("https://other.example.test", "new-secret", "new-password")
                                .restoreEnumerator(context, early));
    }

    @Test
    @SuppressWarnings("unchecked")
    void restoresTerminalAndSignalsCompletionOnlyOnce() throws Exception {
        AkeneoSource source =
                source("https://pim.example.test", "fixture-secret", "fixture-password");
        SourceSplitEnumerator.Context<AkeneoSplit> coordinator =
                mock(SourceSplitEnumerator.Context.class);
        AkeneoSplit terminal = source.createEnumerator(coordinator).snapshotState(1);
        terminal.nextGroup();

        SourceReader.Context context = mock(SourceReader.Context.class);
        Collector<SeaTunnelRow> collector = mock(Collector.class);
        try (SourceReader<SeaTunnelRow, AkeneoSplit> reader = source.createReader(context)) {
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
     * Actual materialized record Strings and page identities must distinguish escaped lone units.
     *
     * <p>The old UTF-8 replacement hash aliases these different admitted records without SHA
     * collision.
     */
    @Test
    void preservesLoneUnitsInTheCompletePageDigest() throws Exception {
        AkeneoConfig config = new AkeneoConfig(usernameOptions("fixture-user"));
        ObjectMapper json = new ObjectMapper();
        String before = "{\"_links\":{},\"_embedded\":{\"items\":[{\"code\":\"one\",\"label\":\"";
        String after = "\"},{\"code\":\"two\"}]}}";
        try (AkeneoHttpTransport transport = new AkeneoHttpTransport(config)) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            AkeneoPage first =
                    AkeneoPage.read(
                            config,
                            AkeneoResource.CATEGORIES,
                            null,
                            new AkeneoSplit.Position(),
                            json.readTree(before + "\\ud800" + after),
                            transport,
                            deadline);
            AkeneoPage second =
                    AkeneoPage.read(
                            config,
                            AkeneoResource.CATEGORIES,
                            null,
                            new AkeneoSplit.Position(),
                            json.readTree(before + "\\ud801" + after),
                            transport,
                            deadline);
            assertNotEquals(first.rows.get(0).record, second.rows.get(0).record);
            assertTrue(first.rows.get(0).record.indexOf((char) 0xd800) >= 0);
            assertTrue(second.rows.get(0).record.indexOf((char) 0xd801) >= 0);
            assertNotEquals(first.digest, second.digest);
            assertEquals(first.rows.get(1).record, second.rows.get(1).record);
        }
    }

    /**
     * Native OAuth JSON preserves distinct username units, so admitted scope must preserve them
     * too.
     *
     * <p>This drives the real Source/Enumerator validation, not a copied hash or live PIM account.
     */
    @Test
    @SuppressWarnings("unchecked")
    void rejectsAReplacementAliasedUsernameOnRestore() throws Exception {
        String firstUser = "fixture-user-" + (char) 0xd800;
        String secondUser = "fixture-user-" + (char) 0xd801;
        ObjectMapper json = new ObjectMapper();
        byte[] firstWire =
                json.writeValueAsBytes(json.createObjectNode().put("username", firstUser));
        byte[] secondWire =
                json.writeValueAsBytes(json.createObjectNode().put("username", secondUser));
        assertFalse(Arrays.equals(firstWire, secondWire));
        assertEquals(firstUser, json.readTree(firstWire).path("username").textValue());
        assertEquals(secondUser, json.readTree(secondWire).path("username").textValue());
        AkeneoSource first = new AkeneoSource(usernameOptions(firstUser));
        AkeneoSource second = new AkeneoSource(usernameOptions(secondUser));
        SourceSplitEnumerator.Context<AkeneoSplit> context =
                mock(SourceSplitEnumerator.Context.class);
        AkeneoSplit checkpoint = first.createEnumerator(context).snapshotState(41);
        assertThrows(
                IllegalArgumentException.class,
                () -> second.restoreEnumerator(context, checkpoint));
    }

    private static ReadonlyConfig usernameOptions(String username) {
        return ReadonlyConfig.fromMap(
                Map.of(
                        "base_url",
                        "https://pim.example.test",
                        "client_id",
                        "fixture-client",
                        "client_secret",
                        "fixture-secret",
                        "username",
                        username,
                        "password",
                        "fixture-password",
                        "resources",
                        Collections.singletonList("categories")));
    }

    private static AkeneoSource source(String origin, String secret, String password) {
        return new AkeneoSource(
                ReadonlyConfig.fromMap(
                        Map.of(
                                "base_url",
                                origin,
                                "client_id",
                                "fixture-client",
                                "client_secret",
                                secret,
                                "username",
                                "fixture-user-id",
                                "password",
                                password,
                                "resources",
                                Collections.singletonList("products"))));
    }
}
