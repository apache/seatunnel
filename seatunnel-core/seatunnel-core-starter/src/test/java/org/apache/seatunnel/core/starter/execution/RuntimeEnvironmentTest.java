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

package org.apache.seatunnel.core.starter.execution;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.configuration.RuntimeJobConfig;
import org.apache.seatunnel.api.source.SeaTunnelJobAware;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class RuntimeEnvironmentTest {

    @Test
    void runtimeViewUsesSubmittedOptionsBeforeMetadataExpansion() {
        Config submitted =
                ConfigFactory.parseString("env {}\nsource { FakeSource { url = placeholder } }");
        Config effective =
                ConfigFactory.parseString(
                        "env { job.mode = STREAMING }\n"
                                + "source { FakeSource { url = resolved, password = injected } }");
        JobContext context = RuntimeEnvironment.createJobContext(effective, submitted);
        Assertions.assertTrue(context.isEnableCheckpoint());
        class Consumer implements SeaTunnelJobAware {
            RuntimeJobConfig source;

            @Override
            public void setRuntimeJobConfig(RuntimeJobConfig config) {
                source = config.get("source").get(0);
            }
        }
        Consumer plugin = new Consumer();
        context.bindRuntimeJobConfig(plugin);
        Assertions.assertEquals("placeholder", plugin.source.get("url").scalar());
        Assertions.assertTrue(plugin.source.get("password").isMissing());
    }

    @Test
    void testEnableCheckpoint() {
        Config config =
                ConfigFactory.parseString(
                        "env {\n" + "  parallelism = 1\n" + "  job.mode = \"BATCH\"\n" + "}");
        Assertions.assertFalse(RuntimeEnvironment.getEnableCheckpoint(config));

        config =
                ConfigFactory.parseString(
                        "env {\n" + "  parallelism = 1\n" + "  job.mode = \"STREAMING\"\n" + "}");
        Assertions.assertTrue(RuntimeEnvironment.getEnableCheckpoint(config));

        config =
                ConfigFactory.parseString(
                        "env {\n"
                                + "  parallelism = 1\n"
                                + "  job.mode = \"BATCH\"\n"
                                + "  checkpoint.interval = 10\n"
                                + "}");
        Assertions.assertTrue(RuntimeEnvironment.getEnableCheckpoint(config));

        config =
                ConfigFactory.parseString(
                        "env {\n"
                                + "  parallelism = 1\n"
                                + "  job.mode = \"BATCH\"\n"
                                + "  execution.checkpoint.interval = 10\n"
                                + "}");
        Assertions.assertTrue(RuntimeEnvironment.getEnableCheckpoint(config));

        config =
                ConfigFactory.parseString(
                        "env {\n"
                                + "  parallelism = 1\n"
                                + "  job.mode = \"BATCH\"\n"
                                + "  checkpoint.interval = 0\n"
                                + "}");
        Assertions.assertFalse(RuntimeEnvironment.getEnableCheckpoint(config));
    }
}
