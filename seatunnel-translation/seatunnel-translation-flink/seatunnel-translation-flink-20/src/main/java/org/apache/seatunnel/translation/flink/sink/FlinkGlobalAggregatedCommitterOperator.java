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

package org.apache.seatunnel.translation.flink.sink;

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SupportCommitterState;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeutils.base.ListSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.api.connector.sink2.Committer;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.runtime.state.StateInitializationContext;
import org.apache.flink.runtime.state.StateSnapshotContext;
import org.apache.flink.streaming.api.connector.sink2.GlobalCommitterOperator;
import org.apache.flink.util.function.SerializableSupplier;

import java.util.Collections;
import java.util.Iterator;
import java.util.List;

/**
 * A {@link GlobalCommitterOperator} that wraps SeaTunnel's {@link SinkAggregatedCommitter}.
 *
 * <p>This operator ensures that the underlying {@link SinkAggregatedCommitter} is created exactly
 * once per operator instance and is properly closed when the operator closes. It also restores the
 * checkpoint ID before state initialization to support recovery.
 *
 * @param <C> The type of commit information.
 * @param <G> The type of global commit information.
 */
final class FlinkGlobalAggregatedCommitterOperator<C, G>
        extends GlobalCommitterOperator<CommitWrapper<C>, G> {

    private static final long serialVersionUID = 1L;

    private final AggregatedCommitterFactory<C, G> factory;
    private transient ListState<List<String>> committerState;

    /**
     * Constructs a new operator.
     *
     * @param aggregatedCommitterSupplier supplier for the {@link SinkAggregatedCommitter}
     * @param committableSerializerSupplier supplier for the serializer of {@link CommitWrapper}
     */
    FlinkGlobalAggregatedCommitterOperator(
            SerializableSupplier<SinkAggregatedCommitter<C, G>> aggregatedCommitterSupplier,
            SerializableSupplier<SimpleVersionedSerializer<CommitWrapper<C>>>
                    committableSerializerSupplier) {
        this(
                new AggregatedCommitterFactory<>(aggregatedCommitterSupplier),
                committableSerializerSupplier);
    }

    private FlinkGlobalAggregatedCommitterOperator(
            AggregatedCommitterFactory<C, G> factory,
            SerializableSupplier<SimpleVersionedSerializer<CommitWrapper<C>>> serializer) {
        super(factory, serializer, true);
        this.factory = factory;
    }

    @Override
    public void initializeState(StateInitializationContext context) throws Exception {
        factory.setRestoredCheckpointId(context.getRestoredCheckpointId());
        if (factory.statefulCommitter != null) {
            // One list per global committer distinguishes an empty snapshot from a legacy restore.
            ListState<List<String>> state =
                    context.getOperatorStateStore()
                            .getListState(
                                    new ListStateDescriptor<>(
                                            "seatunnel-aggregated-committer-state",
                                            new ListSerializer<>(StringSerializer.INSTANCE)));
            Iterator<List<String>> entries = state.get().iterator();
            if (entries.hasNext() || !context.isRestored()) {
                List<String> restored =
                        entries.hasNext() ? entries.next() : Collections.emptyList();
                if (entries.hasNext()) {
                    throw new IllegalStateException("Expected a single global committer snapshot");
                }
                // The parent may replay pending committables during initialization.
                factory.statefulCommitter.initializeCommitterState(restored);
                committerState = state;
            }
        }
        super.initializeState(context);
    }

    @Override
    public void snapshotState(StateSnapshotContext context) throws Exception {
        super.snapshotState(context);
        if (committerState != null) {
            committerState.update(
                    Collections.singletonList(factory.statefulCommitter.snapshotCommitterState()));
        }
    }

    @Override
    public void close() throws Exception {
        Exception firstException = null;
        Committer<CommitWrapper<C>> committer = factory.committer;
        if (committer != null) {
            try {
                committer.close();
            } catch (Exception e) {
                firstException = e;
            }
        }
        try {
            super.close();
        } catch (Exception e) {
            if (firstException == null) {
                firstException = e;
            } else {
                firstException.addSuppressed(e);
            }
        }
        if (firstException != null) {
            throw firstException;
        }
    }

    /**
     * A factory that creates and holds a single instance of {@link FlinkSimpleAggregatedCommitter}.
     *
     * <p>This factory is serializable, but after deserialization it will create a new instance when
     * requested. However, it is guaranteed that {@link #get()} is called only once by the Flink
     * runtime ({@link GlobalCommitterOperator#setup}).
     *
     * @param <C> commit type
     * @param <G> global commit type
     */
    private static class AggregatedCommitterFactory<C, G>
            implements SerializableSupplier<Committer<CommitWrapper<C>>> {

        private static final long serialVersionUID = 1L;

        private final SerializableSupplier<SinkAggregatedCommitter<C, G>> supplier;
        private transient FlinkSimpleAggregatedCommitter<C, G> committer;
        private transient SupportCommitterState statefulCommitter;

        AggregatedCommitterFactory(SerializableSupplier<SinkAggregatedCommitter<C, G>> supplier) {
            this.supplier = supplier;
        }

        @Override
        public Committer<CommitWrapper<C>> get() {
            if (committer == null) {
                SinkAggregatedCommitter<C, G> delegate = supplier.get();
                committer = new FlinkSimpleAggregatedCommitter<>(delegate);
                if (delegate instanceof SupportCommitterState) {
                    statefulCommitter = (SupportCommitterState) delegate;
                }
            }
            return committer;
        }

        void setRestoredCheckpointId(java.util.OptionalLong restoredCheckpointId) {
            if (committer != null) {
                committer.setRestoredCheckpointId(restoredCheckpointId);
            }
        }
    }
}
