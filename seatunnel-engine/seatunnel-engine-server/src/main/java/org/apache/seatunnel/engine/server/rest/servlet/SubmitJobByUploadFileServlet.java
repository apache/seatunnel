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

package org.apache.seatunnel.engine.server.rest.servlet;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigParseOptions;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigSyntax;

import org.apache.seatunnel.config.sql.SqlConfigBuilder;
import org.apache.seatunnel.core.starter.utils.ConfigShadeUtils;
import org.apache.seatunnel.engine.server.rest.ConfigFormat;
import org.apache.seatunnel.engine.server.rest.HazelcastRestNodeContext;
import org.apache.seatunnel.engine.server.rest.RestNodeContext;
import org.apache.seatunnel.engine.server.rest.service.JobInfoService;

import org.apache.commons.io.IOUtils;

import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.Part;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

@Slf4j
public class SubmitJobByUploadFileServlet extends BaseServlet {
    private final JobInfoService jobInfoService;

    public SubmitJobByUploadFileServlet(RestNodeContext nodeContext) {
        super(nodeContext);
        this.jobInfoService = new JobInfoService(nodeContext);
    }

    /**
     * Creates the component on a Hazelcast member.
     *
     * @param nodeEngine node engine of the member
     */
    public SubmitJobByUploadFileServlet(NodeEngineImpl nodeEngine) {
        this(HazelcastRestNodeContext.of(nodeEngine));
    }

    @Override
    public void doPost(HttpServletRequest req, HttpServletResponse resp)
            throws IOException, ServletException {

        Part filePart = req.getPart("config_file");
        String submittedFileName = filePart.getSubmittedFileName();
        String content = IOUtils.toString(filePart.getInputStream(), StandardCharsets.UTF_8);
        Config config;

        log.info("Processing uploaded config file: {}", submittedFileName);
        ConfigFormat configFormat = detectConfigFormat(submittedFileName);
        switch (configFormat) {
            case JSON:
                config =
                        ConfigFactory.parseString(
                                content,
                                ConfigParseOptions.defaults().setSyntax(ConfigSyntax.JSON));
                break;
            case SQL:
                config = SqlConfigBuilder.of(content);
                break;
            case HOCON:
            default:
                config = ConfigFactory.parseString(content);
                break;
        }

        config = ConfigShadeUtils.decryptConfig(config);

        writeJson(resp, jobInfoService.submitJob(getParameterMap(req), config));
    }

    private ConfigFormat detectConfigFormat(String fileName) {
        if (fileName == null) {
            return ConfigFormat.JSON;
        }

        if (fileName.endsWith(".json")) {
            return ConfigFormat.JSON;
        } else if (fileName.endsWith(".sql")) {
            return ConfigFormat.SQL;
        } else {
            return ConfigFormat.HOCON;
        }
    }
}
