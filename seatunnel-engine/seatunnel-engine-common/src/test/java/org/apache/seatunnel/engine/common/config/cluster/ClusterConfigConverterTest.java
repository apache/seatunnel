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

package org.apache.seatunnel.engine.common.config.cluster;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ClusterConfigConverterTest {

    @Test
    void turnsMembersIntoNumberedVoters() {
        ClusterConfig config =
                ClusterConfigConverter.fromHazelcastCluster(
                        "prod",
                        Arrays.asList("host1:5701", "host2", "host3:5703"),
                        "/data/seatunnel/metadata",
                        5803);

        assertEquals(ClusterBackend.RAFT, config.getBackend());
        assertEquals("prod", config.getName());
        assertEquals("/data/seatunnel/metadata", config.getController().getMetadataDirectory());
        assertEquals(3, config.getController().getVoters().size());
        assertEquals("1", config.getController().getVoters().get(0).getId());
        assertEquals("host1", config.getController().getVoters().get(0).getHost());
        assertEquals(5803, config.getController().getVoters().get(0).getPort());
        assertEquals("host2", config.getController().getVoters().get(1).getHost());
        assertEquals("host3", config.getController().getVoters().get(2).getHost());
    }

    @Test
    void keepsAnIpv6LiteralWithoutItsPort() {
        ClusterConfig config =
                ClusterConfigConverter.fromHazelcastCluster(
                        "prod", Collections.singletonList("[::1]:5701"), "/data/metadata", 5803);

        assertEquals("::1", config.getController().getVoters().get(0).getHost());
        assertEquals("::1:5803", config.getController().getVoters().get(0).address());
    }

    @Test
    void rendersTheClusterSectionDeterministically() {
        ClusterConfig config =
                ClusterConfigConverter.fromHazelcastCluster(
                        "prod", Collections.singletonList("host1"), "/data/metadata", 5803);

        String yaml = ClusterConfigConverter.toYaml(config);

        assertTrue(yaml.startsWith("seatunnel:\n  engine:\n    cluster:\n"));
        assertTrue(yaml.contains("      backend: raft\n"));
        assertTrue(yaml.contains("      name: prod\n"));
        assertTrue(yaml.contains("          - \"1@host1:5803\"\n"));
        assertTrue(yaml.contains("        metadata-dir: /data/metadata\n"));
        assertEquals(yaml, ClusterConfigConverter.toYaml(config));
    }

    @Test
    void rejectsInputThatCannotDescribeAQuorum() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClusterConfigConverter.fromHazelcastCluster(
                                "prod", Collections.emptyList(), "/data/metadata", 5803));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClusterConfigConverter.fromHazelcastCluster(
                                "prod", Collections.singletonList("host1"), " ", 5803));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClusterConfigConverter.fromHazelcastCluster(
                                "prod", Collections.singletonList("host1"), "/data/metadata", 0));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClusterConfigConverter.fromHazelcastCluster(
                                " ", Collections.singletonList("host1"), "/data/metadata", 5803));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ClusterConfigConverter.fromHazelcastCluster(
                                "prod", Collections.singletonList(" "), "/data/metadata", 5803));
    }
}
