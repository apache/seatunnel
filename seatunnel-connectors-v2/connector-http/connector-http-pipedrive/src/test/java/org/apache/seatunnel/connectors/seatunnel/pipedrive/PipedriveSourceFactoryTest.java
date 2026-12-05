/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.pipedrive;

import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.factory.FactoryUtil;
import org.apache.seatunnel.api.table.factory.TableSourceFactory;
import org.apache.seatunnel.common.constants.JobMode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PipedriveSourceFactoryTest {
    static Map<String, Object> options() {
        Map<String, Object> options = new LinkedHashMap<>();
        options.put("base_url", "https://example.pipedrive.com/api/v2");
        options.put("token", "dummy-secret-token");
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("id", "bigint");
        fields.put("title", "string");
        fields.put("value", "decimal(30,18)");
        fields.put("custom_fields", "map<string,decimal(30,18)>");
        options.put("schema", Map.of("fields", fields));
        return options;
    }

    static ReadonlyConfig config(Map<String, Object> values) {
        return ReadonlyConfig.fromConfig(ConfigFactory.parseMap(values));
    }

    @Test
    void discoversFactoryAndEnforcesBatchAndSingleReader() throws Exception {
        assertEquals(
                PipedriveSourceFactory.class,
                FactoryUtil.discoverFactory(
                                getClass().getClassLoader(), TableSourceFactory.class, "Pipedrive")
                        .getClass());
        assertNotNull(
                FactoryUtil.discoverFactory(
                        getClass().getClassLoader(), TableSourceFactory.class, "Http"));
        PipedriveSource source = new PipedriveSource(config(options()));
        assertEquals("Pipedrive", source.getPluginName());
        assertEquals(Boundedness.BOUNDED, source.getBoundedness());
        assertEquals(
                4, source.getProducedCatalogTables().get(0).getSeaTunnelRowType().getTotalFields());
        JobContext job = mock(JobContext.class);
        when(job.getJobMode()).thenReturn(JobMode.BATCH);
        source.setJobContext(job);
        when(job.getJobMode()).thenReturn(JobMode.STREAMING);
        assertThrows(IllegalArgumentException.class, () -> source.setJobContext(job));
        SourceReader.Context context = mock(SourceReader.Context.class);
        when(context.getIndexOfSubtask()).thenReturn(1);
        assertThrows(IllegalArgumentException.class, () -> source.createReader(context));
    }

    @Test
    void defaultsAndEquivalentTimeOffsets() {
        Map<String, Object> values = options();
        values.put("updated_since", "2026-01-01T01:00:00+01:00");
        values.put("updated_until", "2026-01-01T00:00:01Z");
        PipedriveConfig cfg = new PipedriveConfig(config(values));
        assertEquals(100, cfg.pageSize);
        assertEquals(3, cfg.retry);
        assertEquals("/api/v2/deals", cfg.dealsUri.getPath());
        values.put("updated_until", "2026-01-01T00:00:00Z");
        assertThrows(IllegalArgumentException.class, () -> new PipedriveConfig(config(values)));
    }

    @Test
    void sourceSurvivesJobGraphSerialization() throws Exception {
        PipedriveSource original = new PipedriveSource(config(options()));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(original);
        }
        PipedriveSource restored;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            restored = (PipedriveSource) in.readObject();
        }
        assertEquals(original.getPluginName(), restored.getPluginName());
        assertEquals(original.getBoundedness(), restored.getBoundedness());
        assertEquals(
                original.getProducedCatalogTables().get(0).getSeaTunnelRowType(),
                restored.getProducedCatalogTables().get(0).getSeaTunnelRowType());
        try (SourceReader<?, ?> reader = restored.createReader(mock(SourceReader.Context.class))) {
            reader.open();
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"https://host/api/v2/", "https://host:8443/api/v2", "https://[::1]/api/v2"})
    void retainsExplicitAuthorityWhileNormalizingOnlyTheApiPath(String root) {
        Map<String, Object> values = options();
        values.put("base_url", root);
        PipedriveConfig cfg = new PipedriveConfig(config(values));
        assertEquals(java.net.URI.create(root).getRawAuthority(), cfg.dealsUri.getRawAuthority());
        assertEquals("/api/v2/deals", cfg.dealsUri.getPath());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "2026-01-01T00:00:00Z",
                "2026-01-01t00:00:00z",
                "2026-01-01T00:00:00.123456+05:30"
            })
    void acceptsRfc3339Bounds(String bound) {
        Map<String, Object> values = options();
        values.put("updated_since", bound);
        assertEquals(bound, new PipedriveConfig(config(values)).updatedSince);
    }

    @ParameterizedTest
    @ValueSource(strings = {"base_url", "token", "schema"})
    void rejectsMissingRequiredOption(String name) {
        Map<String, Object> values = options();
        values.remove(name);
        assertThrows(RuntimeException.class, () -> new PipedriveSource(config(values)));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                " ",
                "2026-01-01",
                "2026-01-01T00:00:00",
                "2026-01-01T00:00Z",
                "2026-02-30T00:00:00Z",
                "2026-01-01T00:00:00+24:00"
            })
    void rejectsInvalidTimeBounds(String value) {
        for (String key : new String[] {"updated_since", "updated_until"}) {
            Map<String, Object> values = options();
            values.put(key, value);
            assertThrows(IllegalArgumentException.class, () -> new PipedriveConfig(config(values)));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "secret token", "secret\r\nInjected: yes", "secret\t", "中文"})
    void rejectsInvalidTokenWithoutEchoingIt(String token) {
        Map<String, Object> values = options();
        values.put("token", token);
        IllegalArgumentException error =
                assertThrows(
                        IllegalArgumentException.class, () -> new PipedriveConfig(config(values)));
        assertFalse(error.toString().contains("secret"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "http://example.pipedrive.com/api/v2",
                "https://user:secret@host/api/v2",
                "https://host/api/v2?token=secret",
                "https://host/api/v2#secret",
                "https://host/api/v1",
                "https://host/api/v2/deals",
                "https://host:99999/api/v2",
                "not a url secret"
            })
    void rejectsUnsafeOrInvalidApiRoot(String url) {
        Map<String, Object> values = options();
        values.put("base_url", url);
        IllegalArgumentException error =
                assertThrows(
                        IllegalArgumentException.class, () -> new PipedriveConfig(config(values)));
        assertFalse(error.toString().contains("secret"));
        assertEquals(null, error.getCause());
    }

    @Test
    void rejectsInvalidNumericOptionsAndEmptySchema() {
        Map<String, int[]> invalid =
                Map.of(
                        "page_size",
                        new int[] {0, 501},
                        "retry",
                        new int[] {-1, 11},
                        "retry_backoff_ms",
                        new int[] {0, 60001},
                        "request_timeout_ms",
                        new int[] {0, 300001});
        invalid.forEach(
                (key, range) -> {
                    for (int value : range) {
                        Map<String, Object> opts = options();
                        opts.put(key, value);
                        assertThrows(
                                IllegalArgumentException.class,
                                () -> new PipedriveConfig(config(opts)));
                    }
                });
        Map<String, Object> opts = options();
        opts.put("schema", Map.of("fields", Map.of()));
        assertThrows(RuntimeException.class, () -> new PipedriveSource(config(opts)));
    }
}
