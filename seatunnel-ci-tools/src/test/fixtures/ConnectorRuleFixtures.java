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

package org.apache.seatunnel.architecture.fixtures;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.sink.SaveModeHandler;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.SupportMultiTableSink;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.sink.SupportResourceShare;
import org.apache.seatunnel.api.sink.SupportSaveMode;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSink;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.connector.TableSink;
import org.apache.seatunnel.api.table.factory.CatalogFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactory;
import org.apache.seatunnel.api.table.factory.TableSinkFactoryContext;
import org.apache.seatunnel.api.table.schema.SchemaChangeType;

import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

public final class ConnectorRuleFixtures {
    private ConnectorRuleFixtures() {}

    public static class WorkingCatalogFactory implements CatalogFactory {
        @Override
        public String factoryIdentifier() {
            return "fixture";
        }

        @Override
        public OptionRule optionRule() {
            return OptionRule.builder().build();
        }

        @Override
        public Catalog createCatalog(String name, ReadonlyConfig options) {
            throw new UnsupportedOperationException();
        }
    }

    public static final class BrokenCatalogFactory extends WorkingCatalogFactory {
        public BrokenCatalogFactory() {
            throw new IllegalStateException("Catalog initialization failed");
        }
    }

    private static class FixtureSink implements SeaTunnelSink<Object, Object, Object, Object> {
        @Override
        public String getPluginName() {
            return "Fixture";
        }

        @Override
        public SinkWriter<Object, Object, Object> createWriter(SinkWriter.Context context) {
            return new FixtureWriter();
        }

        @Override
        public Optional<CatalogTable> getWriteCatalogTable() {
            return Optional.empty();
        }
    }

    private static class DeclaredWriterSink extends FixtureSink implements SupportMultiTableSink {
        @Override
        public FixtureWriter createWriter(SinkWriter.Context context) {
            return new FixtureWriter();
        }
    }

    private static final class GenericWriterSink extends FixtureSink implements SupportMultiTableSink {}

    public static final class GenericWriterSinkFactory
            implements TableSinkFactory<Object, Object, Object, Object> {
        @Override
        public String factoryIdentifier() {
            return "Fixture";
        }

        @Override
        public OptionRule optionRule() {
            return OptionRule.builder().build();
        }

        @Override
        public TableSink<Object, Object, Object, Object> createSink(TableSinkFactoryContext context) {
            return GenericWriterSink::new;
        }
    }

    private static final class InvalidRestoreSink extends DeclaredWriterSink {
        @Override
        public SinkWriter<Object, Object, Object> restoreWriter(SinkWriter.Context context, List<Object> states) {
            return new PlainWriter();
        }
    }

    private static final class NullStateRestoreSink extends DeclaredWriterSink {
        @Override
        public FixtureWriter restoreWriter(SinkWriter.Context context, List<Object> states) {
            return states.isEmpty() ? new FixtureWriter() : null;
        }
    }

    private static final class ThrowingRestoreSink extends DeclaredWriterSink {
        @Override
        public SinkWriter<Object, Object, Object> restoreWriter(SinkWriter.Context context, List<Object> states) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class NullSupplierRestoreSink extends DeclaredWriterSink {
        @Override
        public FixtureWriter restoreWriter(SinkWriter.Context context, List<Object> states) {
            Supplier<FixtureWriter> writer = () -> null;
            return writer.get();
        }
    }

    private static final class ValidatingRestoreSink extends DeclaredWriterSink {
        @Override
        public FixtureWriter restoreWriter(SinkWriter.Context context, List<Object> states) {
            if (states.isEmpty()) {
                throw new IllegalArgumentException("Missing writer state");
            }
            return new FixtureWriter();
        }
    }

    private static final class SupplierRestoreSink extends DeclaredWriterSink {
        @Override
        public SinkWriter<Object, Object, Object> restoreWriter(
                SinkWriter.Context context, List<Object> states) {
            if (states.isEmpty()) {
                Supplier<FixtureWriter> maker = FixtureWriter::new;
                return maker.get();
            }
            Supplier<SinkWriter<Object, Object, Object>> maker =
                    states.size() == 1 ? FixtureWriter::new : () -> new FixtureWriter();
            return maker.get();
        }
    }

    private static final class InvalidSupplierRestoreSink extends DeclaredWriterSink {
        @Override
        public SinkWriter<Object, Object, Object> restoreWriter(
                SinkWriter.Context context, List<Object> states) {
            Supplier<SinkWriter<Object, Object, Object>> maker = () -> new PlainWriter();
            return maker.get();
        }
    }

    private static class InstanceSupplierRestoreSink extends DeclaredWriterSink {
        @Override
        public SinkWriter<Object, Object, Object> restoreWriter(
                SinkWriter.Context context, List<Object> states) {
            Supplier<SinkWriter<Object, Object, Object>> maker =
                    states.isEmpty() ? () -> createWriter(context) : this::restoredWriter;
            return maker.get();
        }

        protected SinkWriter<Object, Object, Object> restoredWriter() {
            return new FixtureWriter();
        }
    }

    private static final class InvalidOverriddenSupplierRestoreSink
            extends InstanceSupplierRestoreSink {
        @Override
        protected SinkWriter<Object, Object, Object> restoredWriter() {
            return new PlainWriter();
        }
    }

    private static final class InvalidInstanceSupplierRestoreSink extends DeclaredWriterSink {
        @Override
        public SinkWriter<Object, Object, Object> restoreWriter(
                SinkWriter.Context context, List<Object> states) {
            Supplier<SinkWriter<Object, Object, Object>> maker = this::plainWriter;
            return maker.get();
        }

        private SinkWriter<Object, Object, Object> plainWriter() {
            return new PlainWriter();
        }
    }

    private static final class UnknownCapabilitySink extends DeclaredWriterSink
            implements SupportResourceShare<Object> {}

    public interface ConnectorCapability extends SupportResourceShare<Object> {}

    private static final class InheritedCapabilitySink extends DeclaredWriterSink
            implements ConnectorCapability {}

    public interface LocalExtension {}

    private static final class AllowedCapabilitySink extends DeclaredWriterSink
            implements LocalExtension, SupportSaveMode, SupportSchemaEvolutionSink {
        @Override
        public Optional<SaveModeHandler> getSaveModeHandler() {
            return Optional.empty();
        }

        @Override
        public List<SchemaChangeType> supports() {
            return Collections.emptyList();
        }
    }

    private static final class OrdinarySink extends FixtureSink implements SupportResourceShare<Object> {}

    private static class PlainWriter implements SinkWriter<Object, Object, Object> {
        @Override
        public void write(Object element) {}

        @Override
        public Optional<Object> prepareCommit() {
            return Optional.empty();
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}
    }

    private static final class FixtureWriter extends PlainWriter
            implements SupportMultiTableSinkWriter<Object> {}
}
