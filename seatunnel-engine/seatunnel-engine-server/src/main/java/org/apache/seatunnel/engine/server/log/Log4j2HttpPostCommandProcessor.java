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

package org.apache.seatunnel.engine.server.log;

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.seatunnel.common.utils.JsonUtils;

import org.apache.logging.log4j.Level;

import com.hazelcast.internal.ascii.TextCommandService;
import com.hazelcast.internal.ascii.rest.HttpCommand;
import com.hazelcast.internal.ascii.rest.HttpCommandProcessor;
import com.hazelcast.internal.ascii.rest.HttpPostCommand;
import com.hazelcast.internal.ascii.rest.HttpPostCommandProcessor;
import com.hazelcast.internal.ascii.rest.RestValue;

import java.nio.charset.StandardCharsets;

import static com.hazelcast.internal.ascii.rest.HttpStatusCode.SC_400;
import static com.hazelcast.internal.ascii.rest.HttpStatusCode.SC_500;

public class Log4j2HttpPostCommandProcessor extends HttpCommandProcessor<HttpPostCommand> {

    private final HttpPostCommandProcessor original;

    public Log4j2HttpPostCommandProcessor(TextCommandService textCommandService) {
        this(textCommandService, new HttpPostCommandProcessor(textCommandService));
    }

    public Log4j2HttpPostCommandProcessor(
            TextCommandService textCommandService,
            HttpPostCommandProcessor httpPostCommandProcessor) {
        super(
                textCommandService,
                textCommandService.getNode().getLogger(Log4j2HttpPostCommandProcessor.class));
        this.original = httpPostCommandProcessor;
    }

    @Override
    public void handleRejection(HttpPostCommand request) {
        handle(request);
    }

    @Override
    public void handle(HttpPostCommand request) {
        String uri = request.getURI();
        if (uri.startsWith(HttpCommandProcessor.URI_LOG_LEVEL)) {
            setLoggerLevel(request);
        } else if (uri.startsWith(HttpCommandProcessor.URI_LOG_LEVEL_RESET)) {
            prepareResponse(SC_500, request, "Reset logger level endpoint disabled!");
            textCommandService.sendResponse(request);
        } else {
            original.handle(request);
        }
    }

    /**
     * Request example:
     *
     * <p>POST {@link HttpCommandProcessor#URI_LOG_LEVEL}
     *
     * <p>Request Body(application/text):
     *
     * <p>your_username&your_password&com.example.logger1&ERROR
     *
     * <p>An unknown level name is rejected with {@code 400} instead of being applied as a {@code
     * null} level, which clears the logger's explicit level rather than leaving it unchanged.
     */
    @SuppressWarnings("MagicNumber")
    private void setLoggerLevel(HttpPostCommand request) {
        try {
            String[] params = decodeParamsAndAuthenticate(request, 4);
            String logger = params[2];
            String levelName = params[3];
            Level level = LogLevels.parse(levelName);
            if (logger == null || logger.trim().isEmpty()) {
                prepareResponse(SC_400, request, "Logger name is required!");
            } else if (level == null) {
                prepareResponse(
                        SC_400,
                        request,
                        "Unknown logger level '"
                                + levelName
                                + "', valid levels are: "
                                + LogLevels.validNames());
            } else {
                LogLevels.apply(logger, level);
                ObjectNode success = JsonUtils.createObjectNode();
                success.put("status", "SUCCESS");
                prepareResponse(
                        request,
                        new RestValue(
                                success.toString().getBytes(StandardCharsets.UTF_8),
                                HttpCommand.CONTENT_TYPE_JSON));
            }
        } catch (Throwable e) {
            prepareResponse(SC_500, request, exceptionResponse(e));
        }
        textCommandService.sendResponse(request);
    }
}
