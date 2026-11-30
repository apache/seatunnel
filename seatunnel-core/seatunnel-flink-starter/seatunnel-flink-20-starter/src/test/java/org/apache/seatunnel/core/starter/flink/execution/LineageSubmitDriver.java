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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.flink.core.execution.JobStatusHook;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;

import java.io.File;
import java.io.FileInputStream;
import java.io.ObjectInputStream;
import java.security.CodeSource;
import java.util.concurrent.TimeUnit;

/**
 * Child entry point for {@link TestLineageSubmitIT}.
 *
 * <p>The parent serializes the {@link JobGraph} that {@code execute(StreamGraph)} would submit.
 * This process is the JobManager: its classpath is Flink plus the copied shaded lib jar, and
 * deserializing the graph loads the status hook from that jar.
 */
public final class LineageSubmitDriver {

    private LineageSubmitDriver() {}

    public static void main(String[] args) throws Exception {
        String mode = args[0];
        File graphFile = new File(args[1]);
        if ("missing-lib".equals(mode)) {
            try {
                readGraph(graphFile);
                System.out.println("UNEXPECTED_SUCCESS");
            } catch (Throwable failure) {
                printChain(failure);
                System.exit(1);
            }
            return;
        }
        JobGraph jobGraph = readGraph(graphFile);
        JobStatusHook hook = jobGraph.getJobStatusHooks().get(0);
        CodeSource source = hook.getClass().getProtectionDomain().getCodeSource();
        System.out.println("HOOK_CODESOURCE=" + source.getLocation());
        MiniClusterConfiguration configuration =
                new MiniClusterConfiguration.Builder()
                        .setNumTaskManagers(1)
                        .setNumSlotsPerTaskManager(1)
                        .withRandomPorts()
                        .build();
        MiniCluster cluster = new MiniCluster(configuration);
        try {
            cluster.start();
            cluster.executeJobBlocking(jobGraph);
            System.out.println("EXECUTED");
        } finally {
            cluster.closeAsync().get(60, TimeUnit.SECONDS);
        }
    }

    private static JobGraph readGraph(File graphFile) throws Exception {
        try (ObjectInputStream input = new ObjectInputStream(new FileInputStream(graphFile))) {
            return (JobGraph) input.readObject();
        }
    }

    private static void printChain(Throwable failure) {
        Throwable current = failure;
        while (current != null && current != current.getCause()) {
            System.out.println(current);
            current = current.getCause();
        }
    }
}
