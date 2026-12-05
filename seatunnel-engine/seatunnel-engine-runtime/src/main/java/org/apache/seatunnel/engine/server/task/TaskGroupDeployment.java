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

package org.apache.seatunnel.engine.server.task;

import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;

import lombok.AllArgsConstructor;
import lombok.Getter;

import java.io.Serializable;
import java.net.URL;
import java.util.List;
import java.util.Set;

/**
 * Deployment of one task group to a worker. Each attempt has its own execution ID. The payload, jar
 * URL and connector identifier at a given index describe the same task. The worker acquires and
 * releases the job class loader separately for every task.
 *
 * <p>The coordinator supplies read-only collections and bytes for the lifetime of an attempt.
 * Keeping those references allows a local deployment to avoid copying the serialized tasks.
 */
@Getter
@AllArgsConstructor
public final class TaskGroupDeployment implements Serializable {
    private static final long serialVersionUID = 1L;

    private final long jobId;
    private final long executionId;
    private final TaskGroupType taskGroupType;
    private final TaskGroupLocation taskGroupLocation;
    private final String taskGroupName;
    private final List<byte[]> taskPayloads;
    private final List<Set<URL>> jars;
    private final List<Set<ConnectorJarIdentifier>> connectorJarIdentifiers;
}
