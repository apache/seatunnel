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

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.Inet6Address;
import java.net.InetSocketAddress;
import java.net.StandardProtocolFamily;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.DatagramChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.seatunnel.connectors.seatunnel.udp.UdpPacketFormat.InvalidDatagram;

/**
 * Owns nonblocking listeners and at most one validated packet tail per port. Polling accepts one
 * row before checkpoint handoff; no receiver thread or unbounded packet queue is introduced.
 */
@Slf4j
final class UdpReader implements SourceReader<SeaTunnelRow, UdpSplit> {
    private final UdpConfig config;
    private final Context context;
    private final String tableId;
    private final ByteBuffer buffer;
    private final int[] separatorPrefix;
    private final long idleNanos;
    private final Counter malformed;
    private final Counter oversized;

    // Assignments originate on an engine operation thread. Socket ownership and timestamps are
    // advanced by the polling thread. The channel registry allows nonblocking cross-thread close.
    private final ConcurrentLinkedQueue<UdpSplit> additions = new ConcurrentLinkedQueue<>();
    private final Map<Integer, Listener> listeners = new LinkedHashMap<>();
    private final Map<Integer, DatagramChannel> channels = new ConcurrentHashMap<>();
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private volatile boolean noMoreSplits;
    // Poller-owned terminal signal; late assignments cannot complete before the expected count.
    private boolean signaledEof;
    // Delivered by the enumerator with each split, including restored terminal ports.
    private int expectedPorts;
    private int nextChannel;

    UdpReader(UdpConfig config, Context context, String tableId) {
        this.config = config;
        this.context = context;
        this.tableId = tableId;
        this.buffer = ByteBuffer.allocate(config.maxDatagram + 1);
        this.idleNanos = TimeUnit.MILLISECONDS.toNanos(config.idleMs);
        this.separatorPrefix = prefix(config.separator);
        malformed = context.getMetricsContext().counter("udpMalformedDatagrams");
        oversized = context.getMetricsContext().counter("udpOversizedDatagrams");
    }

    @Override
    public void open() {}

    /**
     * Validates whole datagrams before output, then accepts at most one row before returning to
     * checkpoint handoff. A pending tail prevents another receive on that same listener.
     */
    @Override
    public void pollNext(Collector<SeaTunnelRow> output) throws IOException {
        synchronized (output.getCheckpointLock()) {
            if (cancelled.get() || signaledEof) {
                return;
            }
            acceptAssignments();
            List<Listener> active = new ArrayList<>();
            for (Listener listener : listeners.values()) {
                if (!listener.finished) {
                    active.add(listener);
                }
            }
            if (!active.isEmpty()) {
                int idle = 0;
                for (int count = 0;
                        count < config.maxPoll && idle < active.size() && !cancelled.get(); ) {
                    nextChannel %= active.size();
                    Listener listener = active.get(nextChannel++);
                    if (listener.finished) {
                        idle++;
                        continue;
                    }
                    if (listener.packet == null) {
                        if (!receive(listener)) {
                            idle++;
                            continue;
                        }
                        count++;
                        idle = 0;
                    }
                    if (listener.packet != null) {
                        emit(listener, output);
                        return;
                    }
                }
            }
            if (!cancelled.get()
                    && noMoreSplits
                    && expectedPorts > 0
                    && listeners.size() == expectedPorts
                    && listeners.values().stream().allMatch(l -> l.finished)) {
                signaledEof = true;
                context.signalNoMoreElement();
            }
        }
    }

    /**
     * Capture both bound listener progress and assignments delivered before their first poll.
     *
     * <p>The engine holds the collector monitor so transitions cannot race a checkpoint snapshot.
     */
    @Override
    public List<UdpSplit> snapshotState(long checkpointId) {
        Map<Integer, UdpSplit> state = new LinkedHashMap<>();
        for (Listener listener : listeners.values()) {
            state.put(
                    listener.port,
                    new UdpSplit(
                            listener.port,
                            listener.finished,
                            expectedPorts,
                            listener.packet == null ? null : listener.packet.snapshot()));
        }
        for (UdpSplit split : additions) {
            state.merge(split.port, split.copy(), UdpSplit::merge);
        }
        return new ArrayList<>(state.values());
    }

    /**
     * Listener ownership and pending tails are captured by snapshotState. UDP has no upstream
     * acknowledgement, so checkpoint completion neither advances nor discards a packet cursor.
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {}

    @Override
    public void addSplits(List<UdpSplit> splits) {
        if (splits.size() > config.ports.size()) {
            throw UdpConfig.invalid("checkpoint contains too many listener assignments");
        }
        for (UdpSplit split : splits) {
            split.verify();
            if (!config.ports.contains(split.port) || split.readerPortCount == 0) {
                throw UdpConfig.invalid("checkpoint contains an invalid listener assignment");
            }
            if (split.pending != null) {
                split.pending.verify(config);
            }
            additions.add(split.copy());
        }
    }

    @Override
    public void handleNoMoreSplits() {
        noMoreSplits = true;
    }

    /**
     * Close the published channel registry independently of the collector monitor. The sticky flag
     *
     * <p>also makes a concurrent listener publication close itself instead of surviving
     * cancellation.
     */
    @Override
    public void cancel() {
        if (cancelled.compareAndSet(false, true)) {
            for (DatagramChannel channel : channels.values()) {
                closeChannel(channel);
            }
            channels.clear();
        }
    }

    @Override
    public void close() {
        cancel();
    }

    private void acceptAssignments() throws IOException {
        UdpSplit split;
        while (!cancelled.get() && (split = additions.poll()) != null) {
            if (expectedPorts != 0 && expectedPorts != split.readerPortCount) {
                throw UdpConfig.invalid("checkpoint listener ownership count changed");
            }
            expectedPorts = split.readerPortCount;
            Listener previous = listeners.get(split.port);
            if (previous == null) {
                Listener listener = new Listener(split, split.finished ? null : listen(split.port));
                listeners.put(split.port, listener);
            } else {
                UdpSplit current =
                        new UdpSplit(
                                previous.port,
                                previous.finished,
                                expectedPorts,
                                previous.packet == null ? null : previous.packet.snapshot());
                UdpSplit merged = UdpSplit.merge(current, split);
                if (merged.finished && !previous.finished) {
                    finish(previous);
                } else if (previous.packet == null && merged.pending != null) {
                    previous.packet = new Packet(merged.pending, null);
                }
            }
        }
    }

    private DatagramChannel listen(int port) throws IOException {
        DatagramChannel channel =
                DatagramChannel.open(
                        config.address instanceof Inet6Address
                                ? StandardProtocolFamily.INET6
                                : StandardProtocolFamily.INET);
        channels.put(port, channel);
        boolean retained = false;
        try {
            if (cancelled.get()) {
                return channel;
            }
            channel.setOption(StandardSocketOptions.SO_REUSEADDR, false);
            channel.setOption(StandardSocketOptions.SO_RCVBUF, config.receiveBuffer);
            channel.configureBlocking(false);
            channel.bind(new InetSocketAddress(config.address, port));
            if (!cancelled.get()) {
                retained = true;
                log.info(
                        "UDP listener ready on port {} (reader {})",
                        port,
                        context.getIndexOfSubtask());
            }
            return channel;
        } catch (IOException e) {
            if (cancelled.get()) {
                return channel;
            }
            throw new IOException("UDP source could not bind configured port " + port, e);
        } finally {
            if (!retained) {
                channels.remove(port, channel);
                closeChannel(channel);
            }
        }
    }

    private boolean receive(Listener listener) throws IOException {
        buffer.clear();
        InetSocketAddress sender;
        try {
            sender = (InetSocketAddress) listener.channel.receive(buffer);
        } catch (ClosedChannelException e) {
            if (cancelled.get()) {
                return false;
            }
            throw e;
        }
        long now = System.nanoTime();
        if (cancelled.get()) {
            return false;
        }
        if (sender == null) {
            if (idleNanos > 0 && now - listener.lastReceived >= idleNanos) {
                finish(listener);
            }
            return false;
        }
        listener.lastReceived = now;
        if (buffer.position() > config.maxDatagram) {
            oversized.inc();
            reject(listener.port, "payload exceeds max_datagram_bytes");
        } else {
            buffer.flip();
            byte[] datagram = new byte[buffer.remaining()];
            buffer.get(datagram);
            List<Object[]> values;
            try {
                values =
                        config.format.decode(
                                ByteBuffer.wrap(datagram),
                                config.separator,
                                separatorPrefix,
                                config.maxRecords);
            } catch (InvalidDatagram e) {
                malformed.inc();
                reject(listener.port, e.getMessage());
                return true;
            }
            if (!values.isEmpty()) {
                listener.packet =
                        new Packet(
                                new UdpSplit.Pending(
                                        datagram,
                                        config.format,
                                        config.separator,
                                        sender.getAddress().getHostAddress(),
                                        sender.getPort(),
                                        values.size(),
                                        0),
                                values);
            }
        }
        return true;
    }

    /*
     * Restored bytes are revalidated completely before skipping the accepted prefix. The cursor
     * changes only after collect returns, under the same monitor used to deep-copy snapshots.
     */
    private void emit(Listener listener, Collector<SeaTunnelRow> output) throws IOException {
        Packet packet = listener.packet;
        if (packet.values == null) {
            packet.saved.verify(config);
            try {
                packet.values =
                        config.format.decode(
                                ByteBuffer.wrap(packet.saved.datagram).asReadOnlyBuffer(),
                                config.separator,
                                separatorPrefix,
                                config.maxRecords);
            } catch (InvalidDatagram e) {
                throw new IOException("UDP checkpoint packet is not valid for restoration");
            }
            if (packet.values.size() != packet.saved.recordCount) {
                throw new IOException("UDP checkpoint packet record count changed");
            }
        }
        if (cancelled.get()) {
            return;
        }
        Object[] payload = packet.values.get(packet.next);
        int size = payload.length;
        Object[] fields = Arrays.copyOf(payload, size + 4);
        fields[size] = packet.saved.senderHost;
        fields[size + 1] = packet.saved.senderPort;
        fields[size + 2] = listener.port;
        fields[size + 3] = packet.next;
        SeaTunnelRow row = new SeaTunnelRow(fields);
        row.setTableId(tableId);
        output.collect(row);
        packet.next++;
        if (packet.next == packet.saved.recordCount) {
            listener.packet = null;
        }
    }

    private void reject(int port, String reason) throws IOException {
        if (config.failMalformed) {
            throw new IOException("UDP source rejected a datagram on port " + port + ": " + reason);
        }
    }

    private void finish(Listener listener) {
        if (listener.packet != null) {
            throw UdpConfig.invalid("cannot finish a listener with an unaccepted packet tail");
        }
        listener.finished = true;
        channels.remove(listener.port, listener.channel);
        closeChannel(listener.channel);
    }

    private static void closeChannel(DatagramChannel channel) {
        try {
            channel.close();
        } catch (IOException e) {
            log.warn("UDP source could not close a listener", e);
        }
    }

    private static int[] prefix(byte[] delimiter) {
        int[] prefix = new int[delimiter.length];
        int matched = 0;
        for (int i = 1; i < delimiter.length; i++) {
            while (matched > 0 && delimiter[i] != delimiter[matched]) {
                matched = prefix[matched - 1];
            }
            if (delimiter[i] == delimiter[matched]) {
                matched++;
            }
            prefix[i] = matched;
        }
        return prefix;
    }

    /**
     * Tracks one port and its inactivity/terminal state on the polling thread. Socket closure is
     *
     * <p>independently visible through the concurrent registry, so cancellation need not own this
     * object.
     */
    private static final class Listener {
        final int port;
        final DatagramChannel channel;
        boolean finished;
        long lastReceived = System.nanoTime();
        Packet packet;

        Listener(UdpSplit split, DatagramChannel channel) {
            this.port = split.port;
            this.channel = channel;
            this.finished = split.finished;
            this.packet = split.pending == null ? null : new Packet(split.pending.copy(), null);
        }
    }

    /**
     * Retains one bounded raw packet and its poll-thread-owned decoded cursor. Checkpoints copy
     * only the raw bytes, provenance and accepted index, never this mutable decoded cache.
     */
    private static final class Packet {
        final UdpSplit.Pending saved;
        List<Object[]> values;
        int next;

        Packet(UdpSplit.Pending saved, List<Object[]> values) {
            this.saved = saved;
            this.values = values;
            this.next = saved.nextRecordIndex;
        }

        UdpSplit.Pending snapshot() {
            return new UdpSplit.Pending(
                    saved.datagram,
                    saved.format,
                    saved.separator,
                    saved.senderHost,
                    saved.senderPort,
                    saved.recordCount,
                    next);
        }
    }
}
