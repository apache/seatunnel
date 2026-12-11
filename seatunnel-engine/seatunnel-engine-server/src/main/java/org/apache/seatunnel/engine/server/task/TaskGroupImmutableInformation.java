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
import org.apache.seatunnel.engine.server.serializable.TaskDataSerializerHook;

import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.AllArgsConstructor;

import java.io.IOException;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

@lombok.Data
@AllArgsConstructor
public class TaskGroupImmutableInformation implements IdentifiedDataSerializable {
    private long jobId;
    // Each deployment generates a new executionId
    private long executionId;

    private TaskGroupType taskGroupType;

    private TaskGroupLocation taskGroupLocation;

    private String taskGroupName;

    private List<Data> tasksData;

    private List<Set<URL>> jars;

    // Set<URL> pluginJarsUrls is a collection of paths stored on the engine for all connector Jar
    // packages and third-party Jar packages that the connector relies on.
    // All storage paths come from the unique identifier obtained after uploading the Jar package
    // through the client.
    // Set<ConnectorJarIdentifier> represents the set of the unique identifier of a Jar package
    // file,
    // which contains more information about the Jar package file, including the name of the
    // connector plugin using the current Jar, the type of the current Jar package, and so on.
    // TODO: Only use Set<ConnectorJarIdentifier>to save more information about the Jar package,
    // including the storage path of the Jar package on the server.
    private List<Set<ConnectorJarIdentifier>> connectorJarIdentifiers;

    /** Owning job run identifier isolating runs that reuse the same jobId. */
    private String jobRunId;

    /** Monotonic 1-based attempt sequence for this task group within {@code jobRunId}. */
    private int attemptSeq;

    /** Expected target worker member UUID so restarted workers reject stale dispatches. */
    private String targetMemberUuid;

    /** Non-renewable deadline (epoch millis, D) after which receipt creation is rejected. */
    private long initDeadlineMs;

    public TaskGroupImmutableInformation() {}

    /**
     * Backward-compatible constructor without explicit run-isolation identity fields.
     *
     * @param jobId job identifier
     * @param executionId unique execution identifier for this attempt
     * @param taskGroupType task group type
     * @param taskGroupLocation task group location
     * @param taskGroupName task group name
     * @param tasksData serialized tasks
     * @param jars connector jar URLs per task
     * @param connectorJarIdentifiers connector jar identifiers per task
     */
    public TaskGroupImmutableInformation(
            long jobId,
            long executionId,
            TaskGroupType taskGroupType,
            TaskGroupLocation taskGroupLocation,
            String taskGroupName,
            List<Data> tasksData,
            List<Set<URL>> jars,
            List<Set<ConnectorJarIdentifier>> connectorJarIdentifiers) {
        this(
                jobId,
                executionId,
                taskGroupType,
                taskGroupLocation,
                taskGroupName,
                tasksData,
                jars,
                connectorJarIdentifiers,
                null,
                0,
                null,
                0L);
    }

    @Override
    public int getFactoryId() {
        return TaskDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return TaskDataSerializerHook.TASK_GROUP_INFO_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(jobId);
        out.writeLong(executionId);
        out.writeObject(taskGroupType);
        out.writeObject(jars);
        out.writeObject(connectorJarIdentifiers);
        out.writeInt(tasksData.size());
        for (Data data : tasksData) {
            IOUtil.writeData(out, data);
        }
        out.writeObject(taskGroupLocation);
        out.writeString(taskGroupName);
        out.writeString(jobRunId);
        out.writeInt(attemptSeq);
        out.writeString(targetMemberUuid);
        out.writeLong(initDeadlineMs);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        jobId = in.readLong();
        executionId = in.readLong();
        taskGroupType = in.readObject();
        jars = in.readObject();
        connectorJarIdentifiers = in.readObject();
        int size = in.readInt();
        tasksData = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            tasksData.add(IOUtil.readData(in));
        }
        taskGroupLocation = in.readObject();
        taskGroupName = in.readString();
        jobRunId = in.readString();
        attemptSeq = in.readInt();
        targetMemberUuid = in.readString();
        initDeadlineMs = in.readLong();
    }
}
