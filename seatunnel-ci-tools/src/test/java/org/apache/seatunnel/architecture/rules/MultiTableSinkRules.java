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

package org.apache.seatunnel.architecture.rules;

import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Interface contracts that the multi-table sink and writer wrappers advertise to the engine. */
public final class MultiTableSinkRules {
    private static final List<String> SINK_INTERFACES =
            Arrays.asList(
                    "org.apache.seatunnel.api.sink.SeaTunnelSink",
                    "org.apache.seatunnel.api.sink.SupportSchemaEvolutionSink",
                    // Interfaces inherited from SeaTunnelSink.
                    "java.io.Serializable",
                    "org.apache.seatunnel.api.common.PluginIdentifierInterface",
                    "org.apache.seatunnel.api.common.SeaTunnelPluginLifeCycle",
                    "org.apache.seatunnel.api.source.SeaTunnelJobAware");

    private static final List<String> WRITER_INTERFACES =
            Arrays.asList(
                    "org.apache.seatunnel.api.sink.SinkWriter",
                    "org.apache.seatunnel.api.sink.SupportSchemaEvolutionSinkWriter");

    private MultiTableSinkRules() {}

    /** Checks the compiled wrapper for new directly or indirectly implemented interfaces. */
    public static void check(JavaClasses api) {
        checkInterfaces(
                api.get("org.apache.seatunnel.api.sink.multitablesink.MultiTableSink"),
                SINK_INTERFACES);
        checkInterfaces(
                api.get("org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkWriter"),
                WRITER_INTERFACES);
    }

    private static void checkInterfaces(JavaClass type, List<String> supported) {
        List<String> unsupported =
                type.getAllRawInterfaces().stream()
                        .map(JavaClass::getName)
                        .filter(name -> !supported.contains(name))
                        .sorted()
                        .collect(Collectors.toList());
        assertTrue(
                unsupported.isEmpty(),
                () ->
                        type.getSimpleName()
                                + " implements new interfaces: "
                                + unsupported
                                + ". Discuss the new contract on dev@seatunnel.apache.org before updating the supported interfaces.");
    }
}
