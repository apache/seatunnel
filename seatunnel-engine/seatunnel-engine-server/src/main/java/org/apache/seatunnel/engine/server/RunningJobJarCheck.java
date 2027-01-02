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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.core.classloader.ConnectorJarLocator;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;

import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;

import java.io.File;
import java.net.URL;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Lists the jars of running jobs that this node cannot find.
 *
 * <p>A node that lacks a jar of a running job fails every task of that job that is deployed to it.
 * This is checked before a node is replaced or given tasks during an upgrade.
 */
public final class RunningJobJarCheck {

    public static final String JOB_ID = "jobId";
    public static final String JOB_NAME = "jobName";
    public static final String JAR = "jar";

    private RunningJobJarCheck() {}

    /**
     * Returns one entry per missing jar of each job.
     *
     * <p>For a job that keeps its jars in the connector jar storage, a node loads the stored files,
     * so those are checked and not the recorded paths.
     */
    public static JsonArray missingJars(
            Collection<JobImmutableInformation> runningJobs, ConnectorJarLocator jarLocator) {
        // jobs share jars: look at each file once
        Map<String, Boolean> found = new HashMap<>();
        JsonArray missing = new JsonArray();
        for (JobImmutableInformation job : runningJobs) {
            List<ConnectorJarIdentifier> stored = job.getPluginJarIdentifiers();
            if (stored != null && !stored.isEmpty()) {
                for (ConnectorJarIdentifier identifier : stored) {
                    String path = identifier.getStoragePath();
                    if (!found.computeIfAbsent(
                            "storage:" + path, key -> path != null && new File(path).exists())) {
                        missing.add(entry(job, String.valueOf(path)));
                    }
                }
                continue;
            }
            if (job.getPluginJarsUrls() == null) {
                continue;
            }
            for (URL jar : job.getPluginJarsUrls()) {
                if (!found.computeIfAbsent(
                        jar.toString(), key -> jarLocator.locate(jar).isPresent())) {
                    missing.add(entry(job, jar.toString()));
                }
            }
        }
        return missing;
    }

    private static JsonObject entry(JobImmutableInformation job, String jar) {
        return new JsonObject()
                .add(JOB_ID, String.valueOf(job.getJobId()))
                .add(JOB_NAME, job.getJobName())
                .add(JAR, jar);
    }
}
