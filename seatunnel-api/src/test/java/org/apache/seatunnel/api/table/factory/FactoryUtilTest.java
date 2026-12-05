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

package org.apache.seatunnel.api.table.factory;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.connector.TableSource;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.google.auto.service.AutoService;

import java.io.Serializable;
import java.util.Collections;
import java.util.HashMap;

import static org.apache.seatunnel.api.options.ConnectorCommonOptions.PLUGIN_NAME;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

class FactoryUtilTest {
    private final ClassLoader loader = getClass().getClassLoader();
    private final CatalogTable table =
            CatalogTable.of(
                    TableIdentifier.of("catalog", "db", "table"),
                    TableSchema.builder().build(),
                    Collections.emptyMap(),
                    Collections.emptyList(),
                    "");

    @Test
    void createsSourceAndSinkOnceWithTheirContexts() {
        ContextFactory factory = spy(new ContextFactory());
        String id = factory.factoryIdentifier();
        ReadonlyConfig config = options(id);

        assertNotNull(
                FactoryUtil.createAndPrepareSource(
                                config, loader, id, unused -> fail(), factory, null)
                        ._1());
        assertNotNull(
                FactoryUtil.createAndPrepareSink(
                        table, config, loader, id, unused -> fail(), factory));

        verify(factory).createSource(any(TableSourceFactoryContext.class));
        verify(factory).createSink(any(TableSinkFactoryContext.class));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "legacy-default-factory-test",
                "forwarding-legacy-factory-test",
                "unregistered-legacy-plugin-test"
            })
    void preparesLegacyPlugins(String id) {
        ReadonlyConfig config = options(id);
        SeaTunnelSource source = mock(SeaTunnelSource.class);
        SeaTunnelSink sink = mock(SeaTunnelSink.class);

        assertSame(
                source,
                FactoryUtil.createAndPrepareSource(config, loader, id, unused -> source, null, null)
                        ._1());
        assertSame(
                sink,
                FactoryUtil.createAndPrepareSink(table, config, loader, id, unused -> sink, null));
        verify(source).prepare(any());
        verify(sink).prepare(any());
        verify(sink).setTypeInfo(table.getSeaTunnelRowType());
    }

    @Test
    void configuredLegacyPluginTakesPrecedenceOverSuppliedFactory() {
        ReadonlyConfig config = options("legacy-default-factory-test");
        ContextFactory supplied = new ContextFactory();
        String id = supplied.factoryIdentifier();
        SeaTunnelSource source = mock(SeaTunnelSource.class);
        SeaTunnelSink sink = mock(SeaTunnelSink.class);

        assertSame(
                source,
                FactoryUtil.createAndPrepareSource(
                                config, loader, id, unused -> source, supplied, null)
                        ._1());
        assertSame(
                sink,
                FactoryUtil.createAndPrepareSink(
                        table, config, loader, id, unused -> sink, supplied));
    }

    @Test
    void preservesErrorsFromImplementedFactories() {
        ContextFactory factory = spy(new ContextFactory());
        String id = factory.factoryIdentifier();
        ReadonlyConfig config = options(id);
        NullPointerException sourceFailure = new NullPointerException("source configuration");
        UnsupportedOperationException sinkFailure =
                new UnsupportedOperationException("sink capability");
        doThrow(sourceFailure).when(factory).createSource(any(TableSourceFactoryContext.class));
        doThrow(sinkFailure).when(factory).createSink(any(TableSinkFactoryContext.class));

        FactoryException source =
                assertThrows(
                        FactoryException.class,
                        () ->
                                FactoryUtil.createAndPrepareSource(
                                        config, loader, id, unused -> fail(), factory, null));
        FactoryException sink =
                assertThrows(
                        FactoryException.class,
                        () ->
                                FactoryUtil.createAndPrepareSink(
                                        table, config, loader, id, unused -> fail(), factory));
        assertSame(sourceFailure, source.getCause());
        assertSame(sinkFailure, sink.getCause());
    }

    private static ReadonlyConfig options(String id) {
        return ReadonlyConfig.fromMap(
                new HashMap<>(Collections.singletonMap(PLUGIN_NAME.key(), id)));
    }

    @AutoService(Factory.class)
    public static class LegacyFactory
            implements TableSourceFactory, TableSinkFactory<Object, Void, Void, Void> {
        @Override
        public String factoryIdentifier() {
            return "legacy-default-factory-test";
        }

        @Override
        public OptionRule optionRule() {
            return OptionRule.builder().build();
        }

        @Override
        public Class<? extends SeaTunnelSource> getSourceClass() {
            return SeaTunnelSource.class;
        }
    }

    @AutoService(Factory.class)
    public static class ForwardingLegacyFactory extends LegacyFactory {
        @Override
        public String factoryIdentifier() {
            return "forwarding-legacy-factory-test";
        }

        @Override
        public <T, SplitT extends SourceSplit, StateT extends Serializable>
                TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
            return super.createSource(context);
        }

        @Override
        public TableSink<Object, Void, Void, Void> createSink(TableSinkFactoryContext context) {
            return super.createSink(context);
        }
    }

    @AutoService(Factory.class)
    public static class ContextFactory extends LegacyFactory {
        @Override
        public String factoryIdentifier() {
            return "context-factory-test";
        }

        @Override
        public <T, SplitT extends SourceSplit, StateT extends Serializable>
                TableSource<T, SplitT, StateT> createSource(TableSourceFactoryContext context) {
            assertNotNull(context, "source factories must receive a usable context");
            return () -> mock(SeaTunnelSource.class);
        }

        @Override
        public TableSink<Object, Void, Void, Void> createSink(TableSinkFactoryContext context) {
            assertNotNull(context, "sink factories must receive a usable context");
            return () -> mock(SeaTunnelSink.class);
        }
    }
}
