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

package org.apache.seatunnel.engine.common.config.cluster;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

import java.util.List;

/** Declares the {@code seatunnel.engine.cluster} keys accepted from {@code seatunnel.yaml}. */
public final class ClusterConfigOptions {

    public static final Option<ClusterBackend> BACKEND =
            Options.key("backend")
                    .enumType(ClusterBackend.class)
                    .defaultValue(ClusterBackend.RAFT)
                    .withDescription(
                            "Cluster control plane. 'raft' selects the embedded quorum control "
                                    + "plane and is the default; 'hazelcast' keeps the existing "
                                    + "behaviour and must be set explicitly when upgrading a "
                                    + "Hazelcast cluster.");

    public static final Option<String> NAME =
            Options.key("name")
                    .stringType()
                    .defaultValue("seatunnel")
                    .withDescription(
                            "Cluster name. Nodes configured with different names never join the "
                                    + "same cluster.");

    public static final Option<String> NODE_ID =
            Options.key("node-id")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Id of this node in controller.voters. Required when this node runs a "
                                    + "controller role.");

    public static final Option<List<String>> CONTROLLER_VOTERS =
            Options.key("voters")
                    .listType()
                    .noDefaultValue()
                    .withDescription(
                            "Voting controllers in the form id@host:port. The list must be the "
                                    + "same on every node; the port is the Raft transport port.");

    public static final Option<String> CONTROLLER_METADATA_DIR =
            Options.key("metadata-dir")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Directory that holds the metadata log, snapshots and blobs of this "
                                    + "controller. Required when this node runs a controller role.");

    public static final Option<Boolean> CONTROLLER_COORDINATOR_ELIGIBLE =
            Options.key("coordinator-eligible")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Whether this controller may be elected leader. Set to false for a "
                                    + "voter that only adds a third vote on a small cluster.");

    public static final Option<Long> CONTROLLER_ELECTION_TIMEOUT_MILLIS =
            Options.key("election-timeout")
                    .longType()
                    .defaultValue(5_000L)
                    .withDescription(
                            "Election timeout in milliseconds; longer values tolerate slower "
                                    + "metadata disks.");

    public static final Option<Long> WORKER_HEARTBEAT_INTERVAL_MILLIS =
            Options.key("heartbeat-interval")
                    .longType()
                    .defaultValue(5_000L)
                    .withDescription("Worker heartbeat interval in milliseconds.");

    public static final Option<Long> WORKER_LEASE_TIMEOUT_MILLIS =
            Options.key("lease-timeout")
                    .longType()
                    .defaultValue(60_000L)
                    .withDescription(
                            "Worker lease timeout in milliseconds. A worker isolates itself at "
                                    + "0.8 times this value, before the coordinator fences it.");

    public static final Option<Integer> WORKER_RPC_FAILURE_THRESHOLD =
            Options.key("rpc-failure-threshold")
                    .intType()
                    .defaultValue(2)
                    .withDescription(
                            "Number of consecutive explicit transport rejections after which a "
                                    + "worker is fenced without waiting for the lease to expire.");

    private ClusterConfigOptions() {}
}
