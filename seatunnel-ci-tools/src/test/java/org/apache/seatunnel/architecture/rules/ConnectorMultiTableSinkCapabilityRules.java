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
import com.tngtech.archunit.core.domain.JavaModifier;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** Guards public Sink interfaces on connector sinks that opt into multi-table wrapping. */
public final class ConnectorMultiTableSinkCapabilityRules {
    private static final String SINK_PACKAGE = "org.apache.seatunnel.api.sink.";
    private static final String SINK = SINK_PACKAGE + "SeaTunnelSink";
    private static final String MULTI_TABLE_SINK = SINK_PACKAGE + "SupportMultiTableSink";

    private ConnectorMultiTableSinkCapabilityRules() {}

    /** Reports new capabilities even when a connector inherits them via a local interface. */
    public static void check(JavaClasses classes, Path apiOutput) {
        JavaClass sinkType = classes.get(SINK);
        Set<String> known =
                new HashSet<>(
                        Arrays.asList(
                                SINK,
                                MULTI_TABLE_SINK,
                                SINK_PACKAGE + "SupportSaveMode",
                                SINK_PACKAGE + "SupportSchemaEvolutionSink"));
        for (JavaClass base : sinkType.getAllRawInterfaces()) {
            known.add(base.getName());
        }

        List<String> violations =
                classes.stream()
                        .filter(
                                sink ->
                                        !sink.isInterface()
                                                && !sink.getModifiers()
                                                        .contains(JavaModifier.ABSTRACT))
                        .filter(
                                sink ->
                                        sink.isAssignableTo(SINK)
                                                && sink.isAssignableTo(MULTI_TABLE_SINK))
                        .filter(sink -> !belongsTo(sink, apiOutput))
                        .flatMap(
                                sink ->
                                        sink.getAllRawInterfaces().stream()
                                                .filter(
                                                        type ->
                                                                type.getModifiers()
                                                                        .contains(
                                                                                JavaModifier
                                                                                        .PUBLIC))
                                                .filter(
                                                        type ->
                                                                type.getName()
                                                                                .startsWith(
                                                                                        SINK_PACKAGE)
                                                                        && belongsTo(
                                                                                type, apiOutput)
                                                                        && !known.contains(
                                                                                type.getName()))
                                                .map(
                                                        type ->
                                                                sink.getName()
                                                                        + " implements "
                                                                        + type.getName()))
                        .sorted()
                        .collect(Collectors.toList());
        assertTrue(
                violations.isEmpty(),
                () ->
                        "Unsupported public Sink capabilities in multi-table mode.\n"
                                + String.join("\n", violations)
                                + "\nDiscuss who should handle each new public Sink capability in multi-table mode"
                                + " on dev@seatunnel.apache.org.");
    }

    private static boolean belongsTo(JavaClass type, Path output) {
        return type.getSource()
                .map(source -> source.getUri())
                .filter(uri -> "file".equals(uri.getScheme()))
                .map(uri -> Paths.get(uri).startsWith(output))
                .orElse(false);
    }
}
