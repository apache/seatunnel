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

package org.apache.seatunnel.engine.core.job;

import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDagCodec;
import org.apache.seatunnel.engine.core.dag.logical.LogicalEdge;
import org.apache.seatunnel.engine.core.dag.logical.LogicalVertex;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.net.URL;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;

class EngineJobPayloadSerializerTest {

    private final EngineJobPayloadSerializer serializer = new EngineJobPayloadSerializer();

    @Test
    void theDagFrameCarriesTheGraphStructure() {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("quorum-job");
        LogicalDag logicalDag = new LogicalDag(jobConfig, new IdGenerator());
        logicalDag.setStartWithSavePoint(false);
        logicalDag.addEdge(new LogicalEdge(1L, 2L));

        byte[] payload = serializer.serialize(logicalDag);

        Assertions.assertTrue(LogicalDagCodec.isEncodedDag(payload));
        Assertions.assertFalse(LogicalDagCodec.isEncodedVertex(payload));
        LogicalDag decoded = (LogicalDag) serializer.deserialize(payload);
        Assertions.assertEquals("quorum-job", decoded.getJobConfig().getName());
        Assertions.assertFalse(decoded.isStartWithSavePoint());
        Assertions.assertEquals(1, decoded.getEdges().size());
        LogicalEdge edge = decoded.getEdges().iterator().next();
        Assertions.assertEquals(1L, edge.getInputVertexId());
        Assertions.assertEquals(2L, edge.getTargetVertexId());
        Assertions.assertTrue(decoded.getLogicalVertexMap().isEmpty());
    }

    @Test
    void aVertexFrameCarriesTheActionAsOpaqueBytes() {
        LogicalVertex vertex = new LogicalVertex(7L, new TestAction("source"), 4);

        byte[] payload = serializer.serialize(vertex);

        Assertions.assertTrue(LogicalDagCodec.isEncodedVertex(payload));
        LogicalVertex decoded = (LogicalVertex) serializer.deserialize(payload);
        Assertions.assertEquals(7L, decoded.getVertexId());
        Assertions.assertEquals(4, decoded.getParallelism());
        Assertions.assertEquals("source", decoded.getAction().getName());
    }

    @Test
    void otherPayloadsStillUseJavaSerialization() {
        byte[] payload = serializer.serialize("task-group");

        Assertions.assertFalse(LogicalDagCodec.isEncodedDag(payload));
        Assertions.assertEquals("task-group", serializer.deserialize(payload));
    }

    @Test
    void aJobDescriptionSurvivesTheQuorumPlane() {
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("quorum-description");
        LogicalDag logicalDag = new LogicalDag(jobConfig, new IdGenerator());
        LogicalVertex vertex = new LogicalVertex(3L, new TestAction("sink"), 2);
        logicalDag.addLogicalVertex(vertex);
        logicalDag.addEdge(new LogicalEdge(1L, 3L));

        JobImmutableInformation description =
                new JobImmutableInformation(
                        9L,
                        "quorum-description",
                        serializer,
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());

        JobImmutableInformation decoded =
                (JobImmutableInformation) serializer.deserialize(serializer.serialize(description));

        Assertions.assertEquals(9L, decoded.getJobId());
        Assertions.assertEquals("quorum-description", decoded.getJobConfig().getName());
        LogicalDag decodedDag = (LogicalDag) serializer.deserialize(decoded.getLogicalDag());
        Assertions.assertEquals(1, decodedDag.getEdges().size());
        LogicalVertex decodedVertex =
                (LogicalVertex) serializer.deserialize(decoded.getLogicalVertexDataList().get(0));
        Assertions.assertEquals(3L, decodedVertex.getVertexId());
        Assertions.assertEquals("sink", decodedVertex.getAction().getName());
    }

    @Test
    void anUnknownFrameVersionIsRejected() {
        byte[] payload = serializer.serialize(new LogicalVertex(1L, new TestAction("v"), 1));
        payload[4] = (byte) 0x7f;

        Assertions.assertThrows(Exception.class, () -> serializer.deserialize(payload));
    }

    private static final class TestAction implements Action {
        private static final long serialVersionUID = 1L;

        private String name;
        private int parallelism = 1;
        private final List<Action> upstreams = new ArrayList<>();

        private TestAction(String name) {
            this.name = name;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public void setName(String name) {
            this.name = name;
        }

        @Override
        public List<Action> getUpstream() {
            return upstreams;
        }

        @Override
        public void addUpstream(Action action) {
            upstreams.add(action);
        }

        @Override
        public int getParallelism() {
            return parallelism;
        }

        @Override
        public void setParallelism(int parallelism) {
            this.parallelism = parallelism;
        }

        @Override
        public long getId() {
            return 1L;
        }

        @Override
        public Set<URL> getJarUrls() {
            return Collections.emptySet();
        }

        @Override
        public Set<ConnectorJarIdentifier> getConnectorJarIdentifiers() {
            return Collections.emptySet();
        }

        @Override
        public org.apache.seatunnel.engine.core.dag.actions.Config getConfig() {
            return null;
        }
    }
}
