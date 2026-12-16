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

import org.apache.seatunnel.api.source.SourceSplit;

import java.io.Serializable;
import java.util.Arrays;

/**
 * Carries one listener and its accepted packet prefix through checkpoint assignment.
 *
 * <p>The bounded raw tail preserves nonreplayable input across row handoffs. Terminal listeners
 * never bind again; the reader-port count still controls completion accounting.
 */
final class UdpSplit implements SourceSplit {
    private static final long serialVersionUID = 2L;

    final int port;
    final boolean finished;
    final int readerPortCount;
    final Pending pending;

    UdpSplit(int port, boolean finished, int readerPortCount) {
        this(port, finished, readerPortCount, null);
    }

    UdpSplit(int port, boolean finished, int readerPortCount, Pending pending) {
        this.port = port;
        this.finished = finished;
        this.readerPortCount = readerPortCount;
        this.pending = pending == null ? null : pending.copy();
        verify();
    }

    @Override
    public String splitId() {
        return Integer.toString(port);
    }

    UdpSplit copy() {
        return new UdpSplit(port, finished, readerPortCount, pending);
    }

    UdpSplit forReader(int count) {
        return new UdpSplit(port, finished, count, pending);
    }

    void verify() {
        if (port < 1 || port > 65535 || readerPortCount < 0 || readerPortCount > 64) {
            throw UdpConfig.invalid("checkpoint contains invalid listener metadata");
        }
        if (pending != null) {
            pending.verify();
            if (finished || readerPortCount == 0) {
                throw UdpConfig.invalid("checkpoint packet has no live listener owner");
            }
        }
    }

    /**
     * Retains payload-bearing progress when a metadata fallback arrives late. Conflicting tails
     * cannot be reconciled by dropping data or guessing which accepted prefix is newer.
     */
    static UdpSplit merge(UdpSplit first, UdpSplit second) {
        first.verify();
        second.verify();
        if (first.port != second.port
                || first.finished && second.pending != null
                || second.finished && first.pending != null) {
            throw UdpConfig.invalid("checkpoint contains conflicting listener progress");
        }
        if (first.pending != null && second.pending != null) {
            if (!first.pending.same(second.pending)) {
                throw UdpConfig.invalid("checkpoint contains conflicting packet progress");
            }
            return first.copy();
        }
        if (first.pending != null || first.finished) {
            return first.copy();
        }
        return second.copy();
    }

    /**
     * Stores an immutable copy of one fully validated datagram and its first unaccepted record.
     * Decoder identity and sender provenance survive restoration without serializing row graphs.
     */
    static final class Pending implements Serializable {
        private static final long serialVersionUID = 2L;

        final byte[] datagram;
        final UdpPacketFormat format;
        final byte[] separator;
        final String senderHost;
        final int senderPort;
        final int recordCount;
        final int nextRecordIndex;

        Pending(
                byte[] datagram,
                UdpPacketFormat format,
                byte[] separator,
                String senderHost,
                int senderPort,
                int recordCount,
                int nextRecordIndex) {
            this.datagram = copyBytes(datagram, 65527);
            this.format = format;
            this.separator = copyBytes(separator, 64);
            this.senderHost = senderHost;
            this.senderPort = senderPort;
            this.recordCount = recordCount;
            this.nextRecordIndex = nextRecordIndex;
            verify();
        }

        Pending copy() {
            verify();
            return new Pending(
                    datagram,
                    format,
                    separator,
                    senderHost,
                    senderPort,
                    recordCount,
                    nextRecordIndex);
        }

        void verify() {
            if (datagram == null
                    || datagram.length > 65527
                    || format == null
                    || separator == null
                    || separator.length > 64
                    || senderHost == null
                    || senderHost.isEmpty()
                    || senderPort < 0
                    || senderPort > 65535
                    || recordCount < 1
                    || recordCount > 1024
                    || nextRecordIndex < 0
                    || nextRecordIndex >= recordCount) {
                throw UdpConfig.invalid("checkpoint contains invalid packet metadata");
            }
        }

        void verify(UdpConfig config) {
            verify();
            if (format != config.format || !Arrays.equals(separator, config.separator)) {
                throw UdpConfig.invalid("checkpoint packet decoding options changed");
            }
            if (datagram.length > config.maxDatagram || recordCount > config.maxRecords) {
                throw UdpConfig.invalid("checkpoint packet exceeds restored admission limits");
            }
        }

        boolean same(Pending other) {
            return format == other.format
                    && senderPort == other.senderPort
                    && recordCount == other.recordCount
                    && nextRecordIndex == other.nextRecordIndex
                    && senderHost.equals(other.senderHost)
                    && Arrays.equals(separator, other.separator)
                    && Arrays.equals(datagram, other.datagram);
        }

        private static byte[] copyBytes(byte[] bytes, int limit) {
            if (bytes == null || bytes.length > limit) {
                throw UdpConfig.invalid("checkpoint contains invalid packet bytes");
            }
            return bytes.clone();
        }
    }
}
