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

import java.util.Objects;

/**
 * One voting controller of the quorum control plane.
 *
 * <p>Voters are configured as {@code id@host:port}; the id is the Raft server id and the address is
 * the Raft transport address, which is separate from the engine RPC port. The voter list is the
 * same on every node, so it doubles as the controller set the metadata log is replicated to.
 */
public final class ControllerVoter {

    private final String id;
    private final String host;
    private final int port;

    /**
     * Creates a voter.
     *
     * @param id Raft server id
     * @param host host other nodes use to reach the Raft port
     * @param port Raft transport port
     */
    public ControllerVoter(String id, String host, int port) {
        this.id = requireText(id, "id");
        this.host = requireText(host, "host");
        if (port <= 0 || port > 65535) {
            throw new IllegalArgumentException("Controller port must be in 1..65535, got " + port);
        }
        this.port = port;
    }

    /**
     * Parses {@code id@host:port}.
     *
     * @param value configured voter
     * @return the voter
     * @throws IllegalArgumentException when the value is malformed
     */
    public static ControllerVoter parse(String value) {
        if (value == null) {
            throw new IllegalArgumentException("Controller voter must not be null");
        }
        String trimmed = value.trim();
        int separator = trimmed.indexOf('@');
        if (separator <= 0 || separator == trimmed.length() - 1) {
            throw new IllegalArgumentException(
                    "Controller voter must use the form id@host:port, got '" + value + "'");
        }
        String id = trimmed.substring(0, separator).trim();
        String address = trimmed.substring(separator + 1).trim();
        int colon = address.lastIndexOf(':');
        if (colon <= 0 || colon == address.length() - 1) {
            throw new IllegalArgumentException(
                    "Controller voter address must use the form host:port, got '" + value + "'");
        }
        String host = address.substring(0, colon).trim();
        try {
            int port = Integer.parseInt(address.substring(colon + 1).trim());
            return new ControllerVoter(id, host, port);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "Controller voter port is not a number in '" + value + "'", e);
        }
    }

    public String getId() {
        return id;
    }

    public String getHost() {
        return host;
    }

    public int getPort() {
        return port;
    }

    /** @return {@code host:port} usable as a Raft peer address */
    public String address() {
        return host + ":" + port;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof ControllerVoter)) {
            return false;
        }
        ControllerVoter that = (ControllerVoter) other;
        return port == that.port && id.equals(that.id) && host.equals(that.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, host, port);
    }

    @Override
    public String toString() {
        return id + "@" + address();
    }

    private static String requireText(String value, String field) {
        Objects.requireNonNull(value, field + " must not be null");
        if (value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be empty");
        }
        return value.trim();
    }
}
