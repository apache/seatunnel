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
import org.apache.seatunnel.engine.compat.hazelcast.HazelcastDeploymentPayloadCodec;
import org.apache.seatunnel.engine.compat.hazelcast.LegacyJobPayloads;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.serializable.JobDataSerializerHook;
import org.apache.seatunnel.engine.serializer.api.DeploymentPayloadCodec;

import com.hazelcast.internal.nio.BufferObjectDataInput;
import com.hazelcast.internal.nio.IOUtil;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.SerializationService;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import lombok.NonNull;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.util.List;

/**
 * Immutable job submission payload shared between the submitter and the engine master.
 *
 * <p>The serialized layout keeps the historic prefix unchanged and appends restore metadata as an
 * optional trailer. Old payloads without the trailer derive restore semantics from {@code
 * isStartWithSavePoint}; new payloads carry explicit {@link RestoreMode} and {@code
 * restoreSourceJobId} values.
 */
public class JobImmutableInformation extends JobDeployment implements IdentifiedDataSerializable {
    private static final long serialVersionUID = -4855875816472110445L;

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
                serializationService,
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
                logicalDag,
                pluginJarsUrls,
                connectorJarIdentifiers,
                new HazelcastDeploymentPayloadCodec(serializationService));
    }

    /** Captures the DAG and its plugin-owned vertices as independently decodable payloads. */
    public JobImmutableInformation(
            long jobId,
            String jobName,
            RestoreMode restoreMode,
            Long restoreSourceJobId,
            @NonNull LogicalDag logicalDag,
            @NonNull List<URL> pluginJarsUrls,
            @NonNull List<ConnectorJarIdentifier> connectorJarIdentifiers,
            DeploymentPayloadCodec codec) {
        super(
                jobId,
                jobName,
                restoreMode,
                restoreSourceJobId,
                logicalDag,
                pluginJarsUrls,
                connectorJarIdentifiers,
                codec);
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
                serializationService,
                logicalDag,
                pluginJarsUrls,
                connectorJarIdentifiers);
    }

    /** Builds the 3.1 envelope without decoding or re-encoding the nested connector payloads. */
    public static JobImmutableInformation forWire(JobDeployment submitted) {
        JobImmutableInformation legacy = new JobImmutableInformation();
        legacy.jobId = submitted.getJobId();
        legacy.jobName = submitted.getJobName();
        legacy.isStartWithSavePoint = submitted.isStartWithSavePoint();
        legacy.restoreMode = submitted.getRestoreMode();
        legacy.restoreSourceJobId = submitted.getRestoreSourceJobId();
        legacy.createTime = submitted.getCreateTime();
        legacy.logicalDagPayload = submitted.getLogicalDagPayload();
        legacy.logicalVertexPayloads.addAll(submitted.getLogicalVertexPayloads());
        legacy.logicalVertexJarsList.addAll(submitted.getLogicalVertexJarsList());
        legacy.jobConfig = LegacyJobPayloads.jobConfig(submitted.getJobConfig());
        legacy.pluginJarsUrls = submitted.getPluginJarsUrls();
        legacy.connectorJarIdentifiers = submitted.getPluginJarIdentifiers();
        return legacy;
    }

    public Data getLogicalDag() {
        return HazelcastDeploymentPayloadCodec.data(logicalDagPayload);
    }

    public List<Data> getLogicalVertexDataList() {
        return HazelcastDeploymentPayloadCodec.asDataList(logicalVertexPayloads);
    }

    @Override
    public JobConfig getJobConfig() {
        return (JobConfig) super.getJobConfig();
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
        out.writeInt(logicalVertexPayloads.size());
        for (int i = 0; i < logicalVertexPayloads.size(); i++) {
            IOUtil.writeData(
                    out, HazelcastDeploymentPayloadCodec.data(logicalVertexPayloads.get(i)));
            out.writeObject(logicalVertexJarsList.get(i));
        }
        IOUtil.writeData(out, HazelcastDeploymentPayloadCodec.data(logicalDagPayload));
        out.writeObject(jobConfig);
        out.writeObject(pluginJarsUrls);
        out.writeObject(connectorJarIdentifiers);
        out.writeInt(restoreMode == null ? RestoreMode.NONE.getCode() : restoreMode.getCode());
        out.writeBoolean(restoreSourceJobId != null);
        if (restoreSourceJobId != null) {
            out.writeLong(restoreSourceJobId);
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
            logicalVertexPayloads.add(HazelcastDeploymentPayloadCodec.bytes(IOUtil.readData(in)));
            logicalVertexJarsList.add(in.readObject());
        }
        logicalDagPayload = HazelcastDeploymentPayloadCodec.bytes(IOUtil.readData(in));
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
