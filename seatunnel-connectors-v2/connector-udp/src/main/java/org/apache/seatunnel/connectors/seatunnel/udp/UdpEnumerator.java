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

package org.apache.seatunnel.connectors.seatunnel.udp;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Assigns each configured port to one reader and retains only coordinator-owned pending splits.
 *
 * <p>Late restored terminal flags participate in assignment accounting before no-more-split
 * signalling.
 */
final class UdpEnumerator implements SourceSplitEnumerator<UdpSplit, UdpEnumerator.State> {
    private final Context<UdpSplit> context;
    private final List<Integer> ports;
    // Coordinator-owned until assignSplit returns; reader snapshots then retain port progress.
    private final Map<Integer, UdpSplit> pending = new LinkedHashMap<>();
    // Tracks delivered ports so an early run cannot signal completion before late restored splits.
    private final Set<Integer> accounted = new HashSet<>();
    private final Set<Integer> signaled = new HashSet<>();
    private boolean running;

    UdpEnumerator(Context<UdpSplit> context, List<Integer> ports, State state) {
        this.context = context;
        this.ports = ports;
        if (context.currentParallelism() < 1 || context.currentParallelism() > ports.size()) {
            throw UdpConfig.invalid("source parallelism must be between 1 and the number of ports");
        }
        if (state == null) {
            ports.forEach(port -> pending.put(port, new UdpSplit(port, false, 0)));
        } else {
            if (!ports.equals(state.ports)) {
                throw UdpConfig.invalid("ports cannot change during checkpoint restore");
            }
            if (state.pending == null || state.pending.size() > ports.size()) {
                throw UdpConfig.invalid("checkpoint contains invalid pending listeners");
            }
            for (UdpSplit split : state.pending) {
                if (split == null || !ports.contains(split.port)) {
                    throw UdpConfig.invalid("checkpoint contains a port absent from this source");
                }
                split.verify();
                pending.merge(split.port, split.copy(), UdpSplit::merge);
            }
        }
    }

    @Override
    public void open() {}

    @Override
    public synchronized void run() {
        running = true;
        assignRegisteredReaders();
    }

    @Override
    public synchronized void close() {
        running = false;
    }

    /**
     * Restores authoritative reader progress over an earlier coordinator-owned fallback. A reader
     * barrier can follow assignment after the coordinator snapshot, so its packet, cursor or
     * terminal flag may legitimately differ from that fallback.
     *
     * <p>Validate the whole returned batch before publication. Empty returns leave undelivered
     * fallbacks intact; late returns still participate in assignment and completion accounting.
     */
    @Override
    public synchronized void addSplitsBack(List<UdpSplit> splits, int subtaskId) {
        if (splits.size() > ports.size()) {
            throw UdpConfig.invalid("checkpoint contains too many returned listeners");
        }
        Map<Integer, UdpSplit> returned = new LinkedHashMap<>();
        for (UdpSplit split : splits) {
            if (split == null || !ports.contains(split.port)) {
                throw UdpConfig.invalid("checkpoint contains a port absent from this source");
            }
            split.verify();
            returned.merge(split.port, split.copy(), UdpSplit::merge);
        }
        pending.putAll(returned);
        if (running) {
            assignRegisteredReaders();
        }
    }

    @Override
    public synchronized int currentUnassignedSplitSize() {
        return pending.size();
    }

    @Override
    public synchronized void handleSplitRequest(int subtaskId) {
        if (running) {
            assign(subtaskId);
        }
    }

    @Override
    public synchronized void registerReader(int subtaskId) {
        if (running) {
            assign(subtaskId);
        }
    }

    /**
     * In-flight listeners are recorded by their readers. Retain coordinator-owned pending ports so
     * an earlier checkpoint taken before delivery can still start the listener.
     */
    @Override
    public synchronized State snapshotState(long checkpointId) {
        return new State(new ArrayList<>(ports), new ArrayList<>(pending.values()));
    }

    /**
     * Pending split ownership is fully captured by snapshotState; completing a checkpoint has no
     * upstream acknowledgement or checkpoint-gated resource to release.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    private void assignRegisteredReaders() {
        for (int reader : context.registeredReaders()) {
            assign(reader);
        }
    }

    private void assign(int reader) {
        int parallelism = context.currentParallelism();
        int expected = (ports.size() - 1 - reader) / parallelism + 1;
        List<UdpSplit> assignment = new ArrayList<>();
        for (int index = reader; index < ports.size(); index += parallelism) {
            int port = ports.get(index);
            UdpSplit split = pending.get(port);
            if (split != null) {
                // Ownership counts may change; the saved datagram and accepted index may not.
                assignment.add(split.forReader(expected));
            }
        }
        if (!assignment.isEmpty()) {
            context.assignSplit(reader, assignment);
            for (UdpSplit split : assignment) {
                pending.remove(split.port);
                accounted.add(split.port);
            }
        }
        // Do not signal an idle-timeout reader before all late restore assignments are known.
        int accountedForReader = 0;
        for (int index = reader; index < ports.size(); index += parallelism) {
            if (accounted.contains(ports.get(index))) {
                accountedForReader++;
            }
        }
        if (accountedForReader == expected && signaled.add(reader)) {
            context.signalNoMoreSplits(reader);
        }
    }

    /**
     * Stores the configured port identities and coordinator-owned pending assignments for
     * restoration.
     *
     * <p>Returned reader tails remain intact until reassignment. Only bounded immutable packet
     * snapshots are retained; live channels and decoded row caches never enter this state.
     */
    static final class State implements Serializable {
        private static final long serialVersionUID = 2L;
        private final List<Integer> ports;
        private final List<UdpSplit> pending;

        private State(List<Integer> ports, List<UdpSplit> pending) {
            this.ports = new ArrayList<>(ports);
            this.pending = new ArrayList<>();
            for (UdpSplit split : pending) {
                this.pending.add(split.copy());
            }
        }
    }
}
