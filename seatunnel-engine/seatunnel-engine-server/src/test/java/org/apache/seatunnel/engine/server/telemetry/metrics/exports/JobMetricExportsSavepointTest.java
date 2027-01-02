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

package org.apache.seatunnel.engine.server.telemetry.metrics.exports;

import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.JobCounter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.spi.impl.NodeEngineImpl;
import io.prometheus.client.Collector.MetricFamilySamples;

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class JobMetricExportsSavepointTest {

    @Test
    void testExportsDoingSavepointAndSavepointDoneJobCounts() throws Exception {
        Node node = mock(Node.class);
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = mock(CoordinatorService.class);

        when(node.getConfig()).thenReturn(new Config().setClusterName("seatunnel"));
        when(node.isMaster()).thenReturn(true);
        when(node.getNodeEngine()).thenReturn(nodeEngine);
        Field nodeEngineField = Node.class.getDeclaredField("nodeEngine");
        nodeEngineField.setAccessible(true);
        nodeEngineField.set(node, nodeEngine);
        when(nodeEngine.getService(SeaTunnelServer.SERVICE_NAME)).thenReturn(server);
        when(server.isMasterNode()).thenReturn(true);
        when(server.isCoordinatorActive()).thenReturn(true);
        when(server.getCoordinatorService()).thenReturn(coordinatorService);
        when(coordinatorService.isCoordinatorActive()).thenReturn(true);
        when(coordinatorService.getJobCountMetrics())
                .thenReturn(new JobCounter(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11));

        List<MetricFamilySamples> families = new JobMetricExports(node).collect();
        Assertions.assertEquals(1, families.size());
        Map<String, Double> byType =
                families.get(0).samples.stream()
                        .collect(
                                Collectors.toMap(
                                        s -> s.labelValues.get(s.labelNames.indexOf("type")),
                                        s -> s.value));

        Assertions.assertEquals(11, byType.size());
        Assertions.assertEquals(10.0, byType.get("doing_savepoint"));
        Assertions.assertEquals(11.0, byType.get("savepoint_done"));
        Assertions.assertEquals(4.0, byType.get("running"));
    }
}
