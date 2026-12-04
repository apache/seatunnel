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
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.log.LogLevels;
import org.apache.seatunnel.engine.server.operation.GetNodeHttpPortOperation;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import org.apache.logging.log4j.Level;

import com.hazelcast.cluster.Member;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;

/**
 * Reads and changes log levels of the node that serves the request, and optionally of every member
 * of the cluster. Runtime overrides are node local and are lost when a node restarts, so the
 * cluster scope is a convenience for the operator and not a replicated setting.
 */
@Slf4j
public class LoggerLevelService extends BaseService {

    public static final String SCOPE = "scope";
    public static final String SCOPE_CLUSTER = "cluster";
    public static final String SCOPE_NODE = "node";
    public static final String LEVEL = "level";

    private static final String NODE = "node";
    private static final String NODES = "nodes";
    private static final String LOGGERS = "loggers";
    private static final String NAME = "name";
    private static final String ORIGIN = "origin";
    private static final String FILE_LEVEL = "fileLevel";
    private static final String PREVIOUS_LEVEL = "previousLevel";
    private static final String STATUS = "status";
    private static final String ERROR = "error";
    private static final String SUCCESS = "SUCCESS";
    private static final String FAILURE = "FAILURE";
    private static final String PARTIAL_FAILURE = "PARTIAL_FAILURE";
    private static final String NO_OVERRIDE = "NO_OVERRIDE";
    private static final int REQUEST_TIMEOUT_MS = 5000;

    public LoggerLevelService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    /** Every logger of the running configuration of this node. */
    public ObjectNode loggers() {
        ArrayNode loggers = JsonUtils.createArrayNode();
        for (Map.Entry<String, Level> logger : LogLevels.loggers().entrySet()) {
            loggers.add(loggerJson(logger.getKey(), logger.getValue()));
        }
        ObjectNode result = JsonUtils.createObjectNode();
        result.put(NODE, nodeId());
        result.set(LOGGERS, loggers);
        return result;
    }

    /** One logger of this node, resolved through its closest configured ancestor. */
    public ObjectNode logger(String name) {
        ObjectNode logger = loggerJson(name, LogLevels.effectiveLevel(name));
        logger.put(NODE, nodeId());
        return logger;
    }

    /**
     * Overrides the level of one logger on this node. The level that was replaced comes from the
     * change itself; the rest of the answer is read afterwards, so a change another request makes
     * in between is already reflected in it.
     */
    public ObjectNode setLevel(String name, Level level, String client) {
        Level previousLevel = LogLevels.apply(name, level);
        log.info(
                "Logger level changed: logger={}, {} -> {}, scope={}, client={}",
                name,
                previousLevel,
                level,
                SCOPE_NODE,
                client);
        ObjectNode result = loggerJson(name, LogLevels.effectiveLevel(name));
        result.put(NODE, nodeId());
        result.put(PREVIOUS_LEVEL, previousLevel == null ? null : previousLevel.name());
        result.put(STATUS, SUCCESS);
        return result;
    }

    /** Reverts one logger of this node to the level it had before the first override. */
    public ObjectNode resetLevel(String name, String client) {
        LogLevels.Reverted reverted = LogLevels.reset(name);
        Level previousLevel = reverted.getPreviousLevel();
        if (reverted.isReverted()) {
            log.info(
                    "Logger level reverted: logger={}, {} -> {}, scope={}, client={}",
                    name,
                    previousLevel,
                    reverted.getLevel(),
                    SCOPE_NODE,
                    client);
        }
        ObjectNode result = loggerJson(name, reverted.getLevel());
        result.put(NODE, nodeId());
        result.put(PREVIOUS_LEVEL, previousLevel == null ? null : previousLevel.name());
        result.put(STATUS, reverted.isReverted() ? SUCCESS : NO_OVERRIDE);
        return result;
    }

    /** Every logger of every member of the cluster. */
    public ObjectNode clusterLoggers(String name) {
        return fanOut("GET", name, null);
    }

    /** Overrides the level of one logger on every member of the cluster. */
    public ObjectNode clusterSetLevel(String name, Level level, String client) {
        log.info(
                "Logger level change requested for the whole cluster: logger={}, level={}, "
                        + "client={}",
                name,
                level,
                client);
        return fanOut("POST", name, level);
    }

    /** Reverts one logger to its pre-override level on every member of the cluster. */
    public ObjectNode clusterResetLevel(String name, String client) {
        log.info(
                "Logger level revert requested for the whole cluster: logger={}, client={}",
                name,
                client);
        return fanOut("DELETE", name, null);
    }

    /**
     * Runs the node local endpoint of every member and collects the answers. Members are
     * independent of each other, so a member that cannot be reached does not undo the change on the
     * members that were already changed; the per member status makes that visible instead.
     */
    private ObjectNode fanOut(String method, String name, Level level) {
        HttpConfig httpConfig = httpConfig();
        ArrayNode nodes = JsonUtils.createArrayNode();
        int reached = 0;
        int failed = 0;
        for (Member member : nodeEngine.getClusterService().getMembers()) {
            String memberId = member.getAddress().getHost();
            try {
                int httpPort =
                        (int)
                                NodeEngineUtil.sendOperationToMemberNode(
                                                nodeEngine,
                                                new GetNodeHttpPortOperation(),
                                                member.getAddress())
                                        .get();
                memberId = member.getAddress().getHost() + ":" + httpPort;
                String url =
                        "http://"
                                + member.getAddress().getHost()
                                + ":"
                                + httpPort
                                + httpConfig.getContextPath()
                                + RestConstant.REST_URL_LOGGERS
                                + (name == null ? "" : "/" + encode(name))
                                + (level == null ? "" : "?" + LEVEL + "=" + encode(level.name()));
                nodes.add(request(url, method, httpConfig));
                reached++;
            } catch (Throwable t) {
                log.warn("Logger level request to member {} failed", memberId, t);
                ObjectNode failure = JsonUtils.createObjectNode();
                failure.put(NODE, memberId);
                failure.put(STATUS, FAILURE);
                failure.put(ERROR, errorMessage(t));
                nodes.add(failure);
                failed++;
            }
        }
        String status = failed == 0 ? SUCCESS : (reached == 0 ? FAILURE : PARTIAL_FAILURE);
        ObjectNode response = JsonUtils.createObjectNode();
        response.put(SCOPE, SCOPE_CLUSTER);
        response.put(STATUS, status);
        if (name != null) {
            response.put(NAME, name);
        }
        if (level != null) {
            response.put(LEVEL, level.name());
        }
        response.set(NODES, nodes);
        return response;
    }

    private ObjectNode request(String url, String method, HttpConfig httpConfig)
            throws IOException {
        HttpURLConnection connection = (HttpURLConnection) new URL(url).openConnection();
        try {
            connection.setRequestMethod(method);
            connection.setConnectTimeout(REQUEST_TIMEOUT_MS);
            connection.setReadTimeout(REQUEST_TIMEOUT_MS);
            if (httpConfig.isEnableBasicAuth()) {
                String credentials =
                        httpConfig.getBasicAuthUsername() + ":" + httpConfig.getBasicAuthPassword();
                connection.setRequestProperty(
                        "Authorization",
                        "Basic "
                                + Base64.getEncoder()
                                        .encodeToString(
                                                credentials.getBytes(StandardCharsets.UTF_8)));
            }
            connection.connect();
            int code = connection.getResponseCode();
            if (code != HttpURLConnection.HTTP_OK) {
                throw new IOException(
                        "HTTP " + code + " from " + url + ": " + read(connection.getErrorStream()));
            }
            return (ObjectNode) JsonUtils.stringToJsonNode(read(connection.getInputStream()));
        } finally {
            connection.disconnect();
        }
    }

    private ObjectNode loggerJson(String name, Level level) {
        ObjectNode logger = JsonUtils.createObjectNode();
        logger.put(NAME, name);
        logger.put(LEVEL, level == null ? null : level.name());
        logger.put(ORIGIN, LogLevels.origin(name));
        Level fileLevel = LogLevels.levelBeforeOverride(name);
        if (fileLevel != null) {
            logger.put(FILE_LEVEL, fileLevel.name());
        }
        return logger;
    }

    private HttpConfig httpConfig() {
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
        if (seaTunnelServer == null) {
            throw new IllegalStateException("SeaTunnel server is not available on this node.");
        }
        return seaTunnelServer.getSeaTunnelConfig().getEngineConfig().getHttpConfig();
    }

    private String nodeId() {
        SeaTunnelServer seaTunnelServer = getSeaTunnelServer(false);
        if (seaTunnelServer == null) {
            throw new IllegalStateException("SeaTunnel server is not available on this node.");
        }
        return nodeEngine.getThisAddress().getHost() + ":" + seaTunnelServer.getHttpPort();
    }

    /**
     * Short reason of a failed member request, the stack trace goes to the node log instead. The
     * root cause is reported, because the wrappers a failed operation collects on the way out
     * ({@code CompletionException} around an {@code ExecutionException} around the real failure)
     * say nothing about what went wrong.
     */
    private static String errorMessage(Throwable t) {
        Throwable cause = t;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        return cause.getMessage() == null
                ? cause.getClass().getName()
                : cause.getClass().getSimpleName() + ": " + cause.getMessage();
    }

    private static String encode(String value) {
        try {
            return URLEncoder.encode(value, StandardCharsets.UTF_8.name());
        } catch (IOException e) {
            throw new IllegalArgumentException("Can not encode '" + value + "'", e);
        }
    }

    private static String read(InputStream stream) throws IOException {
        if (stream == null) {
            return "";
        }
        try (InputStream input = stream;
                ByteArrayOutputStream output = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[4096];
            int length;
            while ((length = input.read(buffer)) != -1) {
                output.write(buffer, 0, length);
            }
            return output.toString(StandardCharsets.UTF_8.name());
        }
    }
}
