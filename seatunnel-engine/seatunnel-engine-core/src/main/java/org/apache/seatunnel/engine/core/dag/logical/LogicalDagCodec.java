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

package org.apache.seatunnel.engine.core.dag.logical;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.serialization.TaskPayloadSerializer;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.utils.IdGenerator;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Objects;

/**
 * Engine-owned, versioned encoding of the logical DAG.
 *
 * <p>The graph structure (edges, job configuration, vertex id and parallelism) is written by this
 * codec, while the connector objects of an action stay opaque {@link TaskPayloadSerializer} bytes.
 * That keeps the DAG readable without Hazelcast, gives the format an explicit version header, and
 * still lets each action be decoded under the class loader of its connector jars.
 *
 * <p>The frame starts with a magic number and a format version. A reader that does not recognize
 * the header must not try to interpret the rest of the bytes.
 */
@Experimental
public final class LogicalDagCodec {

    /** Frame magic, ASCII {@code SEDG}. */
    public static final int MAGIC = 0x53454447;

    /** Current format version. Increment when the layout changes incompatibly. */
    public static final int FORMAT_VERSION = 1;

    private static final byte TYPE_DAG = 1;
    private static final byte TYPE_VERTEX = 2;
    private static final int MAX_PAYLOAD_LENGTH = 512 * 1024 * 1024;

    private final TaskPayloadSerializer objectSerializer;

    /**
     * Creates the codec.
     *
     * @param objectSerializer codec for the objects nested inside the graph, such as the job
     *     configuration and each vertex action
     */
    public LogicalDagCodec(TaskPayloadSerializer objectSerializer) {
        this.objectSerializer = Objects.requireNonNull(objectSerializer, "objectSerializer");
    }

    /** Returns whether the payload starts with this codec's frame header. */
    public static boolean isEncodedDag(byte[] payload) {
        return payload != null
                && payload.length >= 9
                && payload[0] == (byte) (MAGIC >>> 24)
                && payload[1] == (byte) (MAGIC >>> 16)
                && payload[2] == (byte) (MAGIC >>> 8)
                && payload[3] == (byte) MAGIC;
    }

    /** Returns whether the payload is an encoded vertex rather than an encoded DAG. */
    public static boolean isEncodedVertex(byte[] payload) {
        return isEncodedDag(payload) && payload[8] == TYPE_VERTEX;
    }

    public byte[] encodeDag(LogicalDag logicalDag) {
        Objects.requireNonNull(logicalDag, "logicalDag");
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(bytes)) {
            writeHeader(out, TYPE_DAG);
            out.writeBoolean(logicalDag.isStartWithSavePoint());
            byte[] jobConfig = objectSerializer.serialize(logicalDag.getJobConfig());
            writePayload(out, jobConfig);
            out.writeInt(logicalDag.getEdges().size());
            for (LogicalEdge edge : logicalDag.getEdges()) {
                out.writeLong(edge.getInputVertexId());
                out.writeLong(edge.getTargetVertexId());
            }
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new ClusterException("Failed to encode the logical DAG", e);
        }
    }

    public LogicalDag decodeDag(byte[] payload) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            requireType(in, TYPE_DAG);
            boolean startWithSavePoint = in.readBoolean();
            JobConfig jobConfig = (JobConfig) objectSerializer.deserialize(readPayload(in));
            LogicalDag logicalDag = new LogicalDag(jobConfig, new IdGenerator());
            logicalDag.setStartWithSavePoint(startWithSavePoint);
            int edgeCount = in.readInt();
            for (int i = 0; i < edgeCount; i++) {
                logicalDag.addEdge(new LogicalEdge(in.readLong(), in.readLong()));
            }
            return logicalDag;
        } catch (IOException e) {
            throw new ClusterException("Failed to decode the logical DAG", e);
        }
    }

    public byte[] encodeVertex(LogicalVertex logicalVertex) {
        Objects.requireNonNull(logicalVertex, "logicalVertex");
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(bytes)) {
            writeHeader(out, TYPE_VERTEX);
            out.writeLong(logicalVertex.getVertexId());
            out.writeInt(logicalVertex.getParallelism());
            writePayload(out, objectSerializer.serialize(logicalVertex.getAction()));
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new ClusterException(
                    "Failed to encode logical vertex " + logicalVertex.getVertexId(), e);
        }
    }

    public LogicalVertex decodeVertex(byte[] payload) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            requireType(in, TYPE_VERTEX);
            long vertexId = in.readLong();
            int parallelism = in.readInt();
            Object action = objectSerializer.deserialize(readPayload(in));
            return new LogicalVertex(
                    vertexId,
                    (org.apache.seatunnel.engine.core.dag.actions.Action) action,
                    parallelism);
        } catch (IOException e) {
            throw new ClusterException("Failed to decode a logical vertex", e);
        }
    }

    private static void writeHeader(DataOutputStream out, byte type) throws IOException {
        out.writeInt(MAGIC);
        out.writeInt(FORMAT_VERSION);
        out.writeByte(type);
    }

    private static void requireType(DataInputStream in, byte expectedType) throws IOException {
        int magic = in.readInt();
        if (magic != MAGIC) {
            throw new ClusterException("The payload is not a logical DAG frame");
        }
        int version = in.readInt();
        if (version != FORMAT_VERSION) {
            throw new ClusterException(
                    "Unsupported logical DAG format version "
                            + version
                            + ", expected "
                            + FORMAT_VERSION);
        }
        byte type = in.readByte();
        if (type != expectedType) {
            throw new ClusterException(
                    "The logical DAG frame holds type "
                            + type
                            + ", but type "
                            + expectedType
                            + " is required");
        }
    }

    private static void writePayload(DataOutputStream out, byte[] payload) throws IOException {
        out.writeInt(payload.length);
        out.write(payload);
    }

    private static byte[] readPayload(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > MAX_PAYLOAD_LENGTH) {
            throw new ClusterException("Invalid logical DAG payload length: " + length);
        }
        byte[] payload = new byte[length];
        in.readFully(payload);
        return payload;
    }
}
