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

package org.apache.seatunnel.engine.core.parse;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.org.apache.commons.lang3.tuple.ImmutablePair;

import org.apache.seatunnel.api.metadata.MetadataConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.exception.JobDefineCheckException;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;

import java.net.URL;
import java.util.List;
import java.util.Set;

/**
 * Constructor-compatible entry point for submitters compiled against SeaTunnel 3.1. The parser
 * itself operates on the engine's job settings and remains shared by all submission transports.
 */
public class MultipleTableJobConfigParser extends JobDefinitionParser {
    public MultipleTableJobConfigParser(
            String jobDefineFilePath, IdGenerator idGenerator, JobConfig jobConfig) {
        super(jobDefineFilePath, idGenerator, jobConfig);
    }

    public MultipleTableJobConfigParser(
            Config seaTunnelJobConfig, IdGenerator idGenerator, JobConfig jobConfig) {
        super(seaTunnelJobConfig, idGenerator, jobConfig);
    }

    public MultipleTableJobConfigParser(
            String jobDefineFilePath,
            IdGenerator idGenerator,
            JobConfig jobConfig,
            List<URL> commonPluginJars,
            boolean isStartWithSavePoint) {
        super(jobDefineFilePath, idGenerator, jobConfig, commonPluginJars, isStartWithSavePoint);
    }

    public MultipleTableJobConfigParser(
            String jobDefineFilePath,
            List<String> variables,
            IdGenerator idGenerator,
            JobConfig jobConfig,
            List<URL> commonPluginJars,
            boolean isStartWithSavePoint,
            List<JobPipelineCheckpointData> pipelineCheckpoints,
            MetadataConfig metaDataConfig) {
        super(
                jobDefineFilePath,
                variables,
                idGenerator,
                jobConfig,
                commonPluginJars,
                isStartWithSavePoint,
                pipelineCheckpoints,
                metaDataConfig);
    }

    public MultipleTableJobConfigParser(
            Config seaTunnelJobConfig,
            IdGenerator idGenerator,
            JobConfig jobConfig,
            List<URL> commonPluginJars,
            boolean isStartWithSavePoint,
            List<JobPipelineCheckpointData> pipelineCheckpoints,
            MetadataConfig metaDataConfig) {
        super(
                seaTunnelJobConfig,
                idGenerator,
                jobConfig,
                commonPluginJars,
                isStartWithSavePoint,
                pipelineCheckpoints,
                metaDataConfig);
    }

    @Override
    public ImmutablePair<List<Action>, Set<URL>> parse(ClassLoaderService service) {
        try {
            return super.parse(service);
        } catch (InvalidJobDefinitionException invalid) {
            throw new JobDefineCheckException(invalid.getMessage(), invalid.getCause());
        }
    }
}
