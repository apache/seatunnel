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

package org.apache.seatunnel.engine.common.config;

import org.apache.seatunnel.engine.common.config.spec.ApplicationSpecification;
import org.apache.seatunnel.engine.config.ApplicationConfiguration;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

/** The 3.1 configuration API for applications using the default cluster provider. */
public final class SeatunnelApplicationConfig {
    private SeatunnelApplicationConfig() {}

    public static final String JOB_CONFIG_KEY = ApplicationConfiguration.JOB_CONFIG_KEY;

    public static Map<String, String> load(Path config, Map<String, String> overrides) {
        return ApplicationConfiguration.load(config, overrides);
    }

    public static ApplicationSpecification parse(Path path, Map<String, String> options) {
        return ApplicationConfiguration.parse(path, options);
    }

    public static ApplicationSpecification parse(String config, Map<String, String> options) {
        return ApplicationConfiguration.parse(config, options);
    }

    public static Properties toProperties(ApplicationSpecification specification) {
        return ApplicationConfiguration.toProperties(specification);
    }

    public static ApplicationSpecification fromProperties(Properties properties)
            throws IOException {
        return ApplicationConfiguration.fromProperties(properties);
    }

    public static String clusterName(String applicationId) {
        return ApplicationConfiguration.clusterName(applicationId);
    }

    public static void configure(SeaTunnelConfig config, String name, String master, int slots) {
        ApplicationConfiguration.configure(config, name, master, slots);
    }

    public static void configureCheckpointRetention(SeaTunnelConfig config) {
        ApplicationConfiguration.configureCheckpointRetention(config);
    }
}
