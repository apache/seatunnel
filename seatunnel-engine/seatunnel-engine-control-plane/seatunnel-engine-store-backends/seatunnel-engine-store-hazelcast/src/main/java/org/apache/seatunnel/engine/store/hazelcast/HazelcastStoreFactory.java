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

package org.apache.seatunnel.engine.store.hazelcast;

import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast.HazelcastCheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.hazelcast.HazelcastCounterStateStore;
import org.apache.seatunnel.engine.store.CheckpointControlStore;
import org.apache.seatunnel.engine.store.CleanupStateStore;
import org.apache.seatunnel.engine.store.ConnectorJarRefCountStore;
import org.apache.seatunnel.engine.store.FinishedJobStateStore;
import org.apache.seatunnel.engine.store.FinishedJobStore;
import org.apache.seatunnel.engine.store.JobInfoStateStore;
import org.apache.seatunnel.engine.store.JobStateStore;
import org.apache.seatunnel.engine.store.SlotProfileStateStore;
import org.apache.seatunnel.engine.store.StateTimestampStateStore;

import com.hazelcast.aggregation.Aggregator;
import com.hazelcast.core.HazelcastInstance;

import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;
import java.util.function.UnaryOperator;

/** Opens distributed state using the physical names and data types understood by 3.1.0 members. */
public final class HazelcastStoreFactory {
    /** Identifier reported by the distributed store and its local statistics. */
    public static final String IDENTIFIER = "hazelcast";

    private final Supplier<HazelcastInstance> member;

    /** Delays access to the member until the node's distributed services are ready. */
    public HazelcastStoreFactory(Supplier<HazelcastInstance> member) {
        this.member = member;
    }

    /** Status records keyed by job ID, pipeline location, or task-group location. */
    public JobStateStore jobStates() {
        return new HazelcastJobStateStore(
                member.get().getMap(EngineStateStoreNames.RUNNING_JOB_STATE));
    }

    /** The ordinal-indexed transition times written alongside each runtime status. */
    public StateTimestampStateStore timestamps() {
        return new HazelcastStateTimestampStateStore(
                member.get().getMap(EngineStateStoreNames.STATE_TIMESTAMPS));
    }

    /** The submitted definition and initialization time retained for coordinator recovery. */
    public <V> JobInfoStateStore<V> jobInfo() {
        return new HazelcastJobInfoStateStore<>(
                member.get().getMap(EngineStateStoreNames.RUNNING_JOB_INFO));
    }

    /** Worker slot assignments keyed by pipeline and then by task-group location. */
    public <P, T, S> SlotProfileStateStore<P, T, S> slots() {
        return new HazelcastSlotProfileStateStore<>(
                member.get().getMap(EngineStateStoreNames.OWNED_SLOT_PROFILES));
    }

    /** Encodes each pipeline's allocation map for compatibility with existing cluster members. */
    public <P, T, S> SlotProfileStateStore<P, T, S> slots(UnaryOperator<Map<T, S>> wireSlots) {
        return new HazelcastSlotProfileStateStore<>(
                member.get().getMap(EngineStateStoreNames.OWNED_SLOT_PROFILES), wireSlots);
    }

    /** Distributed reference counts for connector artifacts still needed by jobs. */
    public <K, V> ConnectorJarRefCountStore<K> jarReferences(
            ToLongFunction<V> count, LongFunction<V> value) {
        return new HazelcastConnectorJarRefCountStore<>(
                member.get().getMap(EngineStateStoreNames.CONNECTOR_JAR_REF_COUNTERS),
                count,
                value);
    }

    /** Opens one named engine counter map; callers supply the storage name used by 3.1.0. */
    public <K> CounterStateStore<K> counter(String name) {
        return new HazelcastCounterStateStore<>(member.get().getMap(name));
    }

    /** The checkpoint progress and history cached for monitoring queries. */
    public CheckpointOverviewStateStore checkpointOverview() {
        return new HazelcastCheckpointOverviewStateStore(
                member.get().getMap(EngineStateStoreNames.CHECKPOINT_MONITOR));
    }

    /** Opens the named pending-cleanup journal shared by outgoing and incoming coordinators. */
    public <K, V> CleanupStateStore<K, V> cleanup(String name) {
        return new HazelcastCleanupStateStore<>(member.get().getMap(name));
    }

    /** Opens a named finished-job payload store supporting retention and expiration listeners. */
    public <V> FinishedJobStore<V> finishedData(String name) {
        return new HazelcastFinishedJobStore<>(member.get().getMap(name));
    }

    /** Opens terminal job statuses with the status-count aggregation executed on their owners. */
    public <V, S> FinishedJobStateStore<V, S> finishedStates(
            Function<Set<Long>, Aggregator<Map.Entry<Long, V>, Map<S, Long>>> counter) {
        return new HazelcastFinishedJobStateStore<>(
                member.get().getMap(EngineStateStoreNames.FINISHED_JOB_STATE), counter);
    }

    /** Binds a pipeline coordinator to its original job/pipeline-prefixed recovery entries. */
    public <T, G> CheckpointControlStore<T, G> checkpoint(long jobId, int pipelineId) {
        return checkpoint(jobId, pipelineId, UnaryOperator.identity());
    }

    public <T, G> CheckpointControlStore<T, G> checkpoint(
            long jobId, int pipelineId, UnaryOperator<T> wireTask) {
        return new HazelcastCheckpointControlStore<>(
                member.get().getMap(EngineStateStoreNames.RUNNING_JOB_STATE),
                jobId,
                pipelineId,
                wireTask);
    }
}
