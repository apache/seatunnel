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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ArrayNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntSupplier;
import java.util.function.Supplier;

@Slf4j
public class SystemMonitoringService {
    private static final int INVALID_METRICS_LOG_INTERVAL_MS = 60_000;
    private static final int INVALID_METRICS_LOG_PREFIX_MAX_LEN = 512;
    private static final int INVALID_METRICS_LOG_TOKEN_MAX_LEN = 128;
    private static final int INVALID_METRICS_LOG_TOKEN_MAX_COUNT = 5;
    private static final AtomicLong LAST_INVALID_METRICS_LOG_TIME_MS = new AtomicLong(0L);
    private final Supplier<Map<ExecutionAddress, Future<String>>> requests;
    private final IntSupplier timeoutSeconds;

    public SystemMonitoringService(
            Supplier<Map<ExecutionAddress, Future<String>>> requests, IntSupplier timeoutSeconds) {
        this.requests = requests;
        this.timeoutSeconds = timeoutSeconds;
    }

    /**
     * Collects one health-metrics entry per cluster member for the system-monitoring-information
     * REST API.
     *
     * <p>Requests are dispatched to every member before any of them is awaited, and all responses
     * are awaited against a single shared deadline, so the total latency of this call is bounded by
     * {@code seatunnel.engine.health-metrics-timeout-seconds} instead of growing with the member
     * count. A member that misses the deadline (or whose request/response fails) is still reported
     * with its address and an {@code error} marker, so consumers can tell which member is missing
     * and why instead of receiving an anonymous empty object.
     */
    public ArrayNode getSystemMonitoringInformationJsonValues() {
        return collectHealthMetrics(requests.get());
    }

    private ObjectNode unfinishedMember(ExecutionAddress address, String reason) {
        ObjectNode memberInfo = JsonUtils.createObjectNode();
        if (address != null) {
            memberInfo.put("host", address.getHostname());
            memberInfo.put("port", address.getPort());
        }
        memberInfo.put("error", reason);
        return memberInfo;
    }

    ArrayNode collectHealthMetrics(Map<ExecutionAddress, Future<String>> futures) {
        int timeoutSeconds = this.timeoutSeconds.getAsInt();
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        ArrayNode jsonValues = JsonUtils.createArrayNode();
        for (Map.Entry<ExecutionAddress, Future<String>> entry : futures.entrySet()) {
            ExecutionAddress address = entry.getKey();
            Future<String> future = entry.getValue();
            if (future == null) {
                jsonValues.add(unfinishedMember(address, "dispatch-failure"));
                continue;
            }
            // clamp to a positive remaining time so already-completed futures are still collected
            // once the shared deadline has passed
            long remainingNanos = Math.max(1L, deadlineNanos - System.nanoTime());
            try {
                String input = future.get(remainingNanos, TimeUnit.NANOSECONDS);
                jsonValues.add(parseSystemMonitoringMetrics(input, address));
            } catch (TimeoutException e) {
                log.warn(
                        "Timeout after {}s waiting for health metrics from {}",
                        timeoutSeconds,
                        address);
                // cancel() only releases the local future; it cannot stop the remote operation
                future.cancel(false);
                jsonValues.add(unfinishedMember(address, "timeout"));
            } catch (InterruptedException e) {
                future.cancel(false);
                Thread.currentThread().interrupt();
                log.warn(
                        "Interrupted while waiting for health metrics from {}, stop waiting for the remaining members",
                        address);
                break;
            } catch (ExecutionException e) {
                log.error("Failed to get cluster health metrics from {}", address, e);
                jsonValues.add(unfinishedMember(address, "execution-failure"));
            }
        }
        return jsonValues;
    }

    private ObjectNode parseSystemMonitoringMetrics(String input, ExecutionAddress memberAddress) {
        ObjectNode jobInfo = JsonUtils.createObjectNode();
        if (input == null || input.isEmpty()) {
            return jobInfo;
        }

        String[] parts = input.split(",\\s+");
        List<String> invalidTokens = new ArrayList<>();
        for (String part : parts) {
            if (part == null) {
                continue;
            }
            String trimmed = part.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int equalIndex = trimmed.indexOf('=');
            if (equalIndex <= 0) {
                if (invalidTokens.size() < INVALID_METRICS_LOG_TOKEN_MAX_COUNT) {
                    invalidTokens.add(truncateForLog(trimmed, INVALID_METRICS_LOG_TOKEN_MAX_LEN));
                }
                continue;
            }
            String key = trimmed.substring(0, equalIndex).trim();
            if (key.isEmpty()) {
                continue;
            }
            String value =
                    equalIndex == trimmed.length() - 1
                            ? ""
                            : trimmed.substring(equalIndex + 1).trim();
            jobInfo.put(key, value);
        }

        if (!invalidTokens.isEmpty() && log.isWarnEnabled() && shouldLogInvalidMetrics()) {
            log.warn(
                    "Ignored malformed cluster health metrics token(s) from member {}, tokens={}, rawPrefix={}",
                    memberAddress == null ? "unknown" : memberAddress,
                    invalidTokens,
                    truncateForLog(input, INVALID_METRICS_LOG_PREFIX_MAX_LEN));
        }

        return jobInfo;
    }

    private static boolean shouldLogInvalidMetrics() {
        long now = System.currentTimeMillis();
        long last = LAST_INVALID_METRICS_LOG_TIME_MS.get();
        if (now - last < INVALID_METRICS_LOG_INTERVAL_MS) {
            return false;
        }
        return LAST_INVALID_METRICS_LOG_TIME_MS.compareAndSet(last, now);
    }

    private static String truncateForLog(String input, int maxLen) {
        if (input == null || maxLen <= 0) {
            return "";
        }
        String normalized = input.replace('\n', ' ').replace('\r', ' ');
        return normalized.length() <= maxLen ? normalized : normalized.substring(0, maxLen) + "...";
    }
}
