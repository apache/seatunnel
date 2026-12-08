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

package org.apache.seatunnel.engine.store;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.MemberEndpoint;
import org.apache.seatunnel.engine.common.job.JobStatus;

import lombok.Getter;

import java.util.Map;
import java.util.ServiceLoader;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;

/**
 * Installs a complete set of control-state stores for one member. Coordinator changes must preserve
 * the records used for job recovery and scheduling.
 */
@Experimental
public interface MemberStateStoreProvider {
    /** Stable value accepted by seatunnel.engine.store.backend. */
    String identifier();

    /**
     * Opens all stores required for job recovery, scheduling, history and monitoring. A provider
     * must arrange for successive coordinators to see the same authoritative records. The member
     * owns the returned handle and closes it on shutdown.
     */
    <J, P, S, D> EngineStateStores<J, P, S, D> open(Context<J, P, S, D> context);

    /**
     * Deployment settings and record contracts supplied to an independent store. Leadership can
     * change during the lifetime of this context. The coordinator supplier returns null while
     * election is in progress. Implementations must fence writes when leadership is lost.
     *
     * @param <J> deferred job cleanup record
     * @param <P> deferred pipeline cleanup record
     * @param <S> finished-job state record
     * @param <D> retained execution graph record
     */
    @Getter
    final class Context<J, P, S, D> {
        private final MemberEndpoint member;
        private final Supplier<MemberEndpoint> coordinator;
        private final BooleanSupplier localCoordinator;
        private final int metricsPartitionCount;
        private final Map<String, String> options;
        private final Class<J> jobCleanupType;
        private final Class<P> pipelineCleanupType;
        private final Class<? extends S> finishedJobStateType;
        private final Class<? extends D> finishedJobGraphType;
        private final Function<S, JobStatus> jobStatus;
        private final ToLongFunction<S> jobId;

        /**
         * Supplies the engine record types and the two fields used to count jobs in retained
         * history. The ID in the record is the one reported to clients and used to exclude jobs
         * that are still running, even when a storage key differs from that ID.
         */
        public Context(
                MemberEndpoint member,
                Supplier<MemberEndpoint> coordinator,
                BooleanSupplier localCoordinator,
                int metricsPartitionCount,
                Map<String, String> options,
                Class<J> jobCleanupType,
                Class<P> pipelineCleanupType,
                Class<? extends S> finishedJobStateType,
                Class<? extends D> finishedJobGraphType,
                Function<S, JobStatus> jobStatus,
                ToLongFunction<S> jobId) {
            this.member = member;
            this.coordinator = coordinator;
            this.localCoordinator = localCoordinator;
            this.metricsPartitionCount = metricsPartitionCount;
            this.options = Map.copyOf(options);
            this.jobCleanupType = jobCleanupType;
            this.pipelineCleanupType = pipelineCleanupType;
            this.finishedJobStateType = finishedJobStateType;
            this.finishedJobGraphType = finishedJobGraphType;
            this.jobStatus = jobStatus;
            this.jobId = jobId;
        }
    }

    /**
     * Resolves exactly one provider before the member accepts jobs. Missing implementations fail
     * startup.
     */
    static MemberStateStoreProvider load(String identifier) {
        MemberStateStoreProvider selected = null;
        for (MemberStateStoreProvider provider :
                ServiceLoader.load(
                        MemberStateStoreProvider.class,
                        MemberStateStoreProvider.class.getClassLoader())) {
            if (identifier.equals(provider.identifier())) {
                if (selected != null) {
                    throw new IllegalArgumentException(
                            "Multiple member state store providers installed for " + identifier);
                }
                selected = provider;
            }
        }
        if (selected == null) {
            throw new IllegalArgumentException(
                    "No complete state store provider installed for " + identifier);
        }
        return selected;
    }
}
