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

import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.engine.core.job.Edge;
import org.apache.seatunnel.engine.core.job.ExecutionAddress;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.VertexInfo;

import com.hazelcast.internal.json.JsonObject;

import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Compiled against 3.1.0 to exercise the original DAG JSON descriptor and serialized history. */
public final class LegacyJobGraphProbe {
    public static void main(String[] args) throws Exception {
        ExecutionAddress master = new ExecutionAddress("coordinator", 5801);
        JobDAGInfo expected =
                new JobDAGInfo(
                        42L,
                        Map.of("parallelism", 4),
                        Map.of(3, List.of(new Edge(21L, 22L))),
                        Map.of(
                                21L,
                                new VertexInfo(
                                        21L,
                                        PluginType.SOURCE,
                                        "sample",
                                        List.of(TablePath.of("db", "events")))),
                        master,
                        Set.of(new ExecutionAddress("worker", 5802)));
        Path path = Path.of(args[1]);
        JobDAGInfo actual;
        if ("write".equals(args[0])) {
            try (ObjectOutputStream output = new ObjectOutputStream(Files.newOutputStream(path))) {
                output.writeObject(expected);
            }
            actual = expected;
        } else {
            try (ObjectInputStream input = new ObjectInputStream(Files.newInputStream(path))) {
                actual = (JobDAGInfo) input.readObject();
            }
        }
        JsonObject json = actual.toJsonObject();
        if (!expected.equals(actual)
                || !"42".equals(json.getString("jobId", ""))
                || !"4".equals(json.get("envOptions").asObject().getString("parallelism", ""))
                || !"22"
                        .equals(
                                json.get("pipelineEdges")
                                        .asObject()
                                        .get("3")
                                        .asArray()
                                        .get(0)
                                        .asObject()
                                        .getString("targetVertexId", ""))
                || !"sample"
                        .equals(
                                json.get("vertexInfoMap")
                                        .asArray()
                                        .get(0)
                                        .asObject()
                                        .getString("vertexName", ""))) {
            throw new AssertionError("DAG topology, execution addresses or JSON changed: " + json);
        }
    }
}
