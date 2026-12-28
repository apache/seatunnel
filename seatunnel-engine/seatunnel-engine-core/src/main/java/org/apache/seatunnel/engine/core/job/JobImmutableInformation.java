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

import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.server.ResolvedWorkerPlan;
import org.apache.seatunnel.engine.common.config.spec.WorkerSpecification;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.serializable.JobDataSerializerHook;

import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.internal.serialization.impl.HeapData;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.NonNull;

import java.io.IOException;
import java.io.Serializable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Immutable job submission payload shared between the submitter and the engine master.
 *
 * <p>The logical DAG and its vertices travel as opaque bytes produced by the active control plane's
 * {@link TaskPayloadSerializer}, so building or reading the payload does not require a Hazelcast
 * serialization service. The serialized layout keeps the historic prefix unchanged and appends
 * restore metadata as an optional trailer; old payloads without the trailer derive restore
 * semantics from {@code isStartWithSavePoint}.
 *
 * <p>The class is also Java-serializable so the quorum control plane can carry the whole job
 * description as one opaque payload. Its own wire form remains the {@code
 * IdentifiedDataSerializable} layout above, which keeps existing clusters compatible.
 */
public class JobImmutableInformation implements IdentifiedDataSerializable, Serializable {
    private static final long serialVersionUID = 1L;

    private long jobId;

    private String jobName;

    private boolean isStartWithSavePoint;

    private RestoreMode restoreMode = RestoreMode.NONE;

    private Long restoreSourceJobId;

    private long createTime;

    private byte[] logicalDag;

    private final List<byte[]> logicalVertexDataList = new ArrayList<>();

    private final List<Set<URL>> logicalVertexJarsList = new ArrayList<>();

    private JobConfig jobConfig;

    private List<URL> pluginJarsUrls;

    // List<URL> pluginJarsUrls is a collection of paths stored on the engine for all connector Jar
    // packages and third-party Jar packages that the connector relies on.
    // All storage paths come from the unique identifier obtained after uploading the Jar package
    // through the client.
    // List<ConnectorJarIdentifier> represents the set of the unique identifier of a Jar package
    // file,
    // which contains more information about the Jar package file, including the name of the
    // connector plugin using the current Jar, the type of the current Jar package, and so on.
    // TODO: Only use List<ConnectorJarIdentifier> to save more information about the Jar package,
    // including the storage path of the Jar package on the server.
    private List<ConnectorJarIdentifier> connectorJarIdentifiers;

    /**
     * Resolved dedicated-worker plan, persisted by the first coordinator that schedules the job.
     *
     * <p>Absent for shared mode and for jobs submitted before dedicated mode existed. It is written
     * as a second trailer after the restore metadata, so old payloads remain readable and old
     * readers ignore it.
     */
    private ResolvedWorkerPlan resolvedWorkerPlan;

    public JobImmutableInformation() {}

    public JobImmutableInformation(
            long jobId,
            String jobName,
            boolean isStartWithSavePoint,
            SerializationService serializationService,
            @NonNull LogicalDag logicalDag,
            @NonNull List<URL> pluginJarsUrls,
            @NonNull List<ConnectorJarIdentifier> connectorJarIdentifiers) {
        this(
                jobId,
                jobName,
                isStartWithSavePoint ? RestoreMode.SAVEPOINT : RestoreMode.NONE,
                isStartWithSavePoint ? jobId : null,
                codec(serializationService),
                logicalDag,
                pluginJarsUrls,
                connectorJarIdentifiers);
    }

    public JobImmutableInformation(
            long jobId,
            String jobName,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            SerializationService serializationService,
            @NonNull LogicalDag logicalDag,
            @NonNull List<URL> pluginJarsUrls,
            @NonNull List<ConnectorJarIdentifier> connectorJarIdentifiers) {
        this(
                jobId,
                jobName,
                restoreMode,
                restoreSourceJobId,
                codec(serializationService),
                logicalDag,
                pluginJarsUrls,
                connectorJarIdentifiers);
    }

    public JobImmutableInformation(
            long jobId,
            String jobName,
            SerializationService serializationService,
            @NonNull LogicalDag logicalDag,
            @NonNull List<URL> pluginJarsUrls,
            @NonNull List<ConnectorJarIdentifier> connectorJarIdentifiers) {
        this(
                jobId,
                jobName,
                false,
                codec(serializationService),
                logicalDag,
                pluginJarsUrls,
                connectorJarIdentifiers);
    }

    public JobImmutableInformation(
            long jobId,
            String jobName,
            boolean isStartWithSavePoint,
            TaskPayloadSerializer serializer,
            @NonNull LogicalDag logicalDag,
            @NonNull List<URL> pluginJarsUrls,
            @NonNull List<ConnectorJarIdentifier> connectorJarIdentifiers) {
        this(
                jobId,
                jobName,
                isStartWithSavePoint ? RestoreMode.SAVEPOINT : RestoreMode.NONE,
                isStartWithSavePoint ? jobId : null,
                serializer,
                logicalDag,
                pluginJarsUrls,
                connectorJarIdentifiers);
    }

    public JobImmutableInformation(
            long jobId,
            String jobName,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            @NonNull TaskPayloadSerializer serializer,
            @NonNull LogicalDag logicalDag,
            @NonNull List<URL> pluginJarsUrls,
            @NonNull List<ConnectorJarIdentifier> connectorJarIdentifiers) {
        this.createTime = System.currentTimeMillis();
        this.jobId = jobId;
        this.jobName = jobName;
        this.restoreMode = restoreMode == null ? RestoreMode.NONE : restoreMode;
        this.restoreSourceJobId = restoreSourceJobId;
        this.isStartWithSavePoint = this.restoreMode == RestoreMode.SAVEPOINT;
        logicalDag
                .getLogicalVertexMap()
                .forEach(
                        (k, v) -> {
                            logicalVertexDataList.add(serializer.serialize(v));
                            logicalVertexJarsList.add(v.getAction().getJarUrls());
                        });
        this.logicalDag = serializer.serialize(logicalDag);
        this.jobConfig = logicalDag.getJobConfig();
        this.pluginJarsUrls = pluginJarsUrls;
        this.connectorJarIdentifiers = connectorJarIdentifiers;
    }

    public JobImmutableInformation(
            long jobId,
            String jobName,
            TaskPayloadSerializer serializer,
            @NonNull LogicalDag logicalDag,
            @NonNull List<URL> pluginJarsUrls,
            @NonNull List<ConnectorJarIdentifier> connectorJarIdentifiers) {
        this(
                jobId,
                jobName,
                false,
                serializer,
                logicalDag,
                pluginJarsUrls,
                connectorJarIdentifiers);
    }

    public long getJobId() {
        return jobId;
    }

    public boolean isStartWithSavePoint() {
        return isStartWithSavePoint;
    }

    public RestoreMode getRestoreMode() {
        return restoreMode;
    }

    public Long getRestoreSourceJobId() {
        return restoreSourceJobId;
    }

    public boolean isRestoreJob() {
        return restoreMode != null && restoreMode.isRestore();
    }

    public long getCreateTime() {
        return createTime;
    }

    public String getJobName() {
        return jobName;
    }

    public byte[] getLogicalDag() {
        return logicalDag;
    }

    /** @return the resolved dedicated-worker plan, or null when the job does not use one */
    public ResolvedWorkerPlan getResolvedWorkerPlan() {
        return resolvedWorkerPlan;
    }

    /**
     * Stores the plan the coordinator resolved for this job.
     *
     * @param resolvedWorkerPlan resolved plan, or null for shared mode
     */
    public void setResolvedWorkerPlan(ResolvedWorkerPlan resolvedWorkerPlan) {
        this.resolvedWorkerPlan = resolvedWorkerPlan;
    }

    public JobConfig getJobConfig() {
        return jobConfig;
    }

    public List<URL> getPluginJarsUrls() {
        return pluginJarsUrls;
    }

    public List<ConnectorJarIdentifier> getPluginJarIdentifiers() {
        return connectorJarIdentifiers;
    }

    public List<byte[]> getLogicalVertexDataList() {
        return logicalVertexDataList;
    }

    public List<Set<URL>> getLogicalVertexJarsList() {
        return logicalVertexJarsList;
    }

    @Override
    public int getFactoryId() {
        return JobDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return JobDataSerializerHook.JOB_IMMUTABLE_INFORMATION;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeLong(jobId);
        out.writeString(jobName);
        out.writeBoolean(isStartWithSavePoint);
        out.writeLong(createTime);
        out.writeInt(logicalVertexDataList.size());
        for (int i = 0; i < logicalVertexDataList.size(); i++) {
            IOUtil.writeData(out, toData(logicalVertexDataList.get(i)));
            out.writeObject(logicalVertexJarsList.get(i));
        }
        IOUtil.writeData(out, toData(logicalDag));
        out.writeObject(jobConfig);
        out.writeObject(pluginJarsUrls);
        out.writeObject(connectorJarIdentifiers);
        out.writeInt(restoreMode == null ? RestoreMode.NONE.getCode() : restoreMode.getCode());
        out.writeBoolean(restoreSourceJobId != null);
        if (restoreSourceJobId != null) {
            out.writeLong(restoreSourceJobId);
        }
        // Second trailer: a resolved dedicated-worker plan. Older readers stop after the restore
        // trailer and never observe these bytes.
        out.writeBoolean(resolvedWorkerPlan != null);
        if (resolvedWorkerPlan != null) {
            out.writeInt(resolvedWorkerPlan.getRequiredSlots());
            out.writeInt(resolvedWorkerPlan.getWorkerSpecification().getMemoryMb());
            out.writeInt(resolvedWorkerPlan.getWorkerSpecification().getCpuCores());
            out.writeInt(resolvedWorkerPlan.getWorkerSpecification().getSlots());
            out.writeInt(resolvedWorkerPlan.getWorkerCount());
        }
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        jobId = in.readLong();
        jobName = in.readString();
        isStartWithSavePoint = in.readBoolean();
        createTime = in.readLong();
        int size = in.readInt();
        for (int i = 0; i < size; i++) {
            logicalVertexDataList.add(fromData(IOUtil.readData(in)));
            logicalVertexJarsList.add(in.readObject());
        }
        logicalDag = fromData(IOUtil.readData(in));
        jobConfig = in.readObject();
        pluginJarsUrls = in.readObject();
        connectorJarIdentifiers = in.readObject();

        restoreMode = isStartWithSavePoint ? RestoreMode.SAVEPOINT : RestoreMode.NONE;
        restoreSourceJobId = isStartWithSavePoint ? jobId : null;
        if (hasRemainingBytes(in)) {
            restoreMode = RestoreMode.fromCode(in.readInt());
            if (in.readBoolean()) {
                restoreSourceJobId = in.readLong();
            } else {
                restoreSourceJobId = null;
            }
        }
        if (hasRemainingBytes(in) && in.readBoolean()) {
            int requiredSlots = in.readInt();
            WorkerSpecification specification =
                    new WorkerSpecification(in.readInt(), in.readInt(), in.readInt());
            resolvedWorkerPlan = new ResolvedWorkerPlan(requiredSlots, specification, in.readInt());
        }
    }

    private static Data toData(byte[] payload) {
        return payload == null ? null : new HeapData(payload);
    }

    private static byte[] fromData(Data data) {
        return data == null ? null : data.toByteArray();
    }

    private static TaskPayloadSerializer codec(SerializationService serializationService) {
        return new TaskPayloadSerializer() {
            @Override
            public byte[] serialize(Object payload) {
                return serializationService.toData(payload).toByteArray();
            }

            @Override
            public Object deserialize(byte[] payload) {
                return serializationService.toObject(new HeapData(payload));
            }
        };
    }

    private static boolean hasRemainingBytes(ObjectDataInput in) throws IOException {
        if (!(in instanceof BufferObjectDataInput)) {
            return false;
        }
        try {
            Method availableMethod = in.getClass().getMethod("available");
            availableMethod.setAccessible(true);
            Object available = availableMethod.invoke(in);
            return available instanceof Integer && ((Integer) available) > 0;
        } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
            throw new IOException("Failed to inspect remaining JobImmutableInformation bytes", e);
        }
    }
}
