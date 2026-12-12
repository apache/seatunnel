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

package org.apache.seatunnel.connectors.seatunnel.salesforce.client;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.connectors.seatunnel.salesforce.config.SalesforceCdcConfig;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * Single-threaded Bayeux long-polling subscription with explicit, bounded replay-based reconnects.
 * No background prefetch or implicit HTTP retry can advance the reader's checkpoint position.
 */
public final class SalesforceStreamingClient implements Closeable {
    private final SalesforceCdcConfig config;
    private final SalesforceClient transport;
    private final ObjectMapper mapper = new ObjectMapper();
    private final Object exchangeLock = new Object();
    private final Object delayLock = new Object();
    private volatile boolean closed;
    private volatile String clientId;
    private long messageId;
    /**
     * Server advice can lengthen the configured delay, but cannot create an unbounded wait.
     *
     * <p>The delay monitor allows cancellation to wake an idle reader immediately.
     */
    private long intervalMs;

    private int consecutiveFailures;

    public SalesforceStreamingClient(SalesforceCdcConfig config) {
        this.config = config;
        transport = SalesforceClient.forStreaming(config.getParameters());
        intervalMs = config.getRetryIntervalMs();
    }

    /**
     * Fetches an ordered response. Any ambiguous transport failure starts a new subscription at the
     * last emitted event, because an HTTP response lost in transit may contain undelivered data.
     */
    public List<JsonNode> poll(long replayId) throws IOException, InterruptedException {
        while (!closed) {
            synchronized (delayLock) {
                if (!closed) {
                    delayLock.wait(intervalMs);
                }
            }
            if (closed) {
                return Collections.emptyList();
            }
            try {
                if (clientId == null) {
                    establishSession();
                    ObjectNode subscribe = message("/meta/subscribe");
                    subscribe.put("subscription", config.getChannel());
                    subscribe
                            .putObject("ext")
                            .putObject("replay")
                            .put(config.getChannel(), replayId);
                    return exchange(subscribe);
                }
                ObjectNode connect = message("/meta/connect");
                connect.put("connectionType", "long-polling");
                connect.putObject("advice")
                        .put(
                                "timeout",
                                Math.min(
                                        30000,
                                        config.getParameters().getRequestTimeoutMs() - 1000));
                List<JsonNode> events = exchange(connect);
                consecutiveFailures = 0;
                return events;
            } catch (IOException transientFailure) {
                resetSession();
                if (closed) {
                    return Collections.emptyList();
                }
                if (consecutiveFailures++ >= config.getMaxRetries()) {
                    throw new IOException(
                            "Salesforce CDC reconnect attempts exhausted for "
                                    + config.getChannel()
                                    + " at replay ID "
                                    + replayId
                                    + "; last failure: "
                                    + transientFailure.getMessage());
                }
            } catch (RuntimeException failure) {
                if (closed) {
                    return Collections.emptyList();
                }
                throw failure;
            }
        }
        return Collections.emptyList();
    }

    /**
     * Handshake and initial connect precede the one subscription for each new client ID.
     *
     * <p>Authentication is renewed after transport failure so an invalid session is not reused.
     */
    private void establishSession() throws IOException {
        synchronized (exchangeLock) {
            if (closed) {
                throw new IOException("CDC client closed");
            }
            transport.authenticateForStreaming();
        }
        ObjectNode handshake = message("/meta/handshake");
        handshake.put("version", "1.0");
        handshake.putArray("supportedConnectionTypes").add("long-polling");
        handshake.putObject("ext").put("replay", true);
        exchange(handshake);
        ObjectNode connect = message("/meta/connect");
        connect.put("connectionType", "long-polling");
        connect.putObject("advice").put("timeout", 0);
        exchange(connect);
    }

    private ObjectNode message(String channel) {
        ObjectNode message = mapper.createObjectNode();
        message.put("channel", channel);
        message.put("id", Long.toString(++messageId));
        if (clientId != null) {
            message.put("clientId", clientId);
        }
        return message;
    }

    /**
     * Validates the protocol acknowledgement before returning any events. Server error bodies are
     * not included in exceptions because they can contain session credentials or customer data.
     */
    private List<JsonNode> exchange(ObjectNode request) throws IOException {
        JsonNode response;
        synchronized (exchangeLock) {
            if (closed) {
                throw new IOException("CDC client closed");
            }
            try {
                response =
                        transport.executeStreamingRequest(
                                request, config.getParameters().getRequestTimeoutMs());
            } catch (IOException failure) {
                throw new IOException(
                        "HTTP transport failure (" + failure.getClass().getSimpleName() + ")");
            }
        }
        if (response == null || !response.isArray()) {
            throw new IllegalStateException("Invalid Salesforce CDC Bayeux response");
        }
        String operation = request.path("channel").asText();
        List<JsonNode> events = new ArrayList<>();
        boolean acknowledged = false;
        for (JsonNode message : response) {
            String channel = message.path("channel").asText();
            if (channel.equals(config.getChannel()) && message.has("data")) {
                events.add(message);
                continue;
            }
            if (!operation.equals(channel) || acknowledged) {
                throw new IllegalStateException("Unexpected Salesforce CDC Bayeux message");
            }
            acknowledged = true;
            JsonNode advice = message.path("advice");
            String reconnect = advice.path("reconnect").asText("retry");
            if (!("retry".equals(reconnect)
                    || "handshake".equals(reconnect)
                    || "none".equals(reconnect))) {
                throw new IllegalStateException("Unsupported Salesforce CDC reconnect advice");
            }
            if (advice.has("interval")) {
                JsonNode interval = advice.path("interval");
                if (!interval.isIntegralNumber()
                        || !interval.canConvertToLong()
                        || interval.longValue() < 0
                        || interval.longValue() > 60000) {
                    throw new IllegalStateException(
                            "Unsupported Salesforce CDC reconnect interval");
                }
                intervalMs = Math.max(config.getRetryIntervalMs(), interval.longValue());
            }
            if (!message.path("successful").isBoolean()
                    || !message.path("successful").booleanValue()) {
                String error = message.path("error").asText();
                String reason = message.path("ext").path("sfdc").path("failureReason").asText();
                if (error.toLowerCase(Locale.ROOT).contains("replay")
                        || reason.toLowerCase(Locale.ROOT).contains("replay")) {
                    throw new IllegalStateException(
                            "Salesforce CDC replay position is invalid or expired for "
                                    + config.getChannel()
                                    + "; refusing to skip changes");
                }
                if ("none".equals(reconnect)) {
                    throw new IllegalStateException(
                            "Salesforce CDC " + operation + " rejected with reconnect=none");
                }
                if ("handshake".equals(reconnect)
                        || error.startsWith("401")
                        || reason.startsWith("401")
                        || error.startsWith("503")
                        || reason.startsWith("503")) {
                    throw new IOException("Bayeux session must reconnect");
                }
                throw new IllegalStateException(
                        "Salesforce CDC "
                                + operation
                                + " rejected; verify channel permissions, replay position and subscription limits");
            }
            if ("none".equals(reconnect)) {
                throw new IllegalStateException("Salesforce CDC server stopped the subscription");
            }
            if ("/meta/handshake".equals(operation)) {
                if (!message.path("clientId").isTextual()
                        || message.path("clientId").asText().isEmpty()
                        || !message.path("ext").path("replay").asBoolean(false)) {
                    throw new IllegalStateException(
                            "Salesforce CDC handshake did not enable durable replay");
                }
                clientId = message.path("clientId").asText();
            }
            if ("/meta/subscribe".equals(operation)
                    && !config.getChannel().equals(message.path("subscription").asText())) {
                throw new IllegalStateException(
                        "Salesforce CDC acknowledged a different subscription");
            }
            if ("handshake".equals(reconnect)) {
                throw new IOException("Bayeux server requested a new handshake");
            }
        }
        if (!acknowledged) {
            throw new IOException("Missing Bayeux acknowledgement");
        }
        return events;
    }

    /**
     * Retires the previous session before attempting another subscription; failure is bounded.
     *
     * <p>A cancelled reader retains its client ID for the final close-time disconnect.
     */
    private void resetSession() {
        synchronized (exchangeLock) {
            if (closed) {
                return;
            }
            if (clientId != null) {
                try {
                    transport.executeStreamingRequest(message("/meta/disconnect"), 1000);
                } catch (IOException | RuntimeException ignored) {
                    // The server expires an unreachable session; no second poll is left running.
                }
            }
            clientId = null;
        }
    }

    /**
     * Cancels without acquiring the exchange lock held by a blocked HTTP operation.
     *
     * <p>Acquiring that lock here would prevent the engine from aborting its own blocked reader.
     */
    public void cancel() {
        closed = true;
        synchronized (delayLock) {
            delayLock.notifyAll();
        }
        transport.cancelStreamingRequest();
    }

    /**
     * Cancels network I/O and retry waits, then best-effort disconnects the server-side session.
     */
    @Override
    public void close() throws IOException {
        cancel();
        synchronized (exchangeLock) {
            try {
                if (clientId != null) {
                    try {
                        transport.executeStreamingRequest(message("/meta/disconnect"), 1000);
                    } catch (IOException | RuntimeException ignored) {
                        // Local resources must close even if the server cannot acknowledge logout.
                    }
                }
            } finally {
                clientId = null;
                transport.close();
            }
        }
    }
}
