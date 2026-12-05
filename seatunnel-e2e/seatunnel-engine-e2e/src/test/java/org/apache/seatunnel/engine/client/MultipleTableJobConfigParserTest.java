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

package org.apache.seatunnel.engine.client;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.common.config.Common;
import org.apache.seatunnel.common.config.DeployMode;
import org.apache.seatunnel.core.starter.utils.ConfigBuilder;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.exception.JobDefineCheckException;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.parse.MultipleTableJobConfigParser;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import scala.Tuple2;

import java.io.IOException;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;

public class MultipleTableJobConfigParserTest {
    @Test
    public void testFailWhenNoSourceTablesRemainAfterDiscovery() throws IOException {
        Common.setDeployMode(DeployMode.CLIENT);
        String filePath =
                Paths.get("src/test/resources/client", "batch_fake_to_console_multi_table.conf")
                        .toString();
        JobConfig jobConfig = new JobConfig();
        jobConfig.setJobContext(new JobContext());
        Config baseConfig = ConfigBuilder.of(Paths.get(filePath));
        Config config =
                ConfigFactory.parseString(
                                "env { multi_table { failure_policy = \"CONTINUE_OTHER_TABLES\" } }")
                        .withFallback(baseConfig);
        MultipleTableJobConfigParser jobConfigParser =
                new MultipleTableJobConfigParser(config, new IdGenerator(), jobConfig) {
                    @Override
                    public Tuple2<String, List<Tuple2<CatalogTable, Action>>> parseSource(
                            int configIndex, Config sourceConfig, ClassLoader classLoader) {
                        return new Tuple2<>("fake", Collections.emptyList());
                    }
                };

        JobDefineCheckException exception =
                Assertions.assertThrows(
                        JobDefineCheckException.class, () -> jobConfigParser.parse(null));
        Assertions.assertTrue(exception.getMessage().contains("No source tables were available"));
    }
}
