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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.api.annotation.Experimental;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.api.tracing.MDCContext;
import org.apache.seatunnel.engine.cluster.exception.ClusterException;
import org.apache.seatunnel.engine.cluster.rpc.RpcMethod;
import org.apache.seatunnel.engine.core.job.ConnectorJar;
import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;
import org.apache.seatunnel.engine.core.job.ConnectorJarType;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskDeployState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupType;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;

import com.hazelcast.cluster.Address;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Wire format of the task-group control surface served by a worker.
 *
 * <p>These methods used to live inside Hazelcast {@code Operation} classes, which tied the
 * reconciliation between a new coordinator and the tasks a worker is already running to the
 * Hazelcast control plane. The bodies now live in {@link TaskRpcService} and speak {@link
 * RpcMethod} plus a versioned frame, so the Hazelcast envelope and the quorum transport call the
 * same handler.
 *
 * <p>Each request frame carries the tracing context of the caller, so a task check keeps its log
 * correlation whichever transport delivered it.
 */
@Experimental
public final class TaskRpc {

    /**
     * Reports whether a worker still runs a task group.
     *
     * <p>A new coordinator uses it to re-attach to tasks that survived a coordinator switch instead
     * of restarting them.
     */
    public static final RpcMethod TASK_GROUP_EXECUTING =
            new RpcMethod("Task", "checkTaskGroupIsExecuting");

    /** Reports the state a task group reached to the coordinator. */
    public static final RpcMethod TASK_STATUS_UPDATE = new RpcMethod("Task", "updateTaskStatus");

    /** Asks a worker to cancel every task of a task group. */
    public static final RpcMethod CANCEL_TASK_GROUP = new RpcMethod("Task", "cancelTaskGroup");

    /** Asks a worker to drop the context it keeps for a finished task group. */
    public static final RpcMethod CLEAN_TASK_GROUP_CONTEXT =
            new RpcMethod("Task", "cleanTaskGroupContext");

    /** Asks the coordinator which member currently runs one task group. */
    public static final RpcMethod TASK_GROUP_ADDRESS = new RpcMethod("Task", "taskGroupAddress");

    /** Asks a worker to close a source reader. */
    public static final RpcMethod CLOSE_READER = new RpcMethod("Task", "closeReader");

    /** Tells a source enumerator that a reader reached the end of its splits. */
    public static final RpcMethod SOURCE_NO_MORE_ELEMENT =
            new RpcMethod("Task", "sourceNoMoreElement");

    /** Delivers a source event from a reader to its enumerator. */
    public static final RpcMethod SOURCE_READER_EVENT = new RpcMethod("Task", "sourceReaderEvent");

    /** Delivers a source event from the enumerator to a reader. */
    public static final RpcMethod SOURCE_ENUMERATOR_EVENT =
            new RpcMethod("Task", "sourceEnumeratorEvent");

    /** Assigns serialized source splits to a reader. */
    public static final RpcMethod ASSIGN_SPLIT = new RpcMethod("Task", "assignSplit");

    /** Asks a source enumerator to assign splits to a reader. */
    public static final RpcMethod REQUEST_SPLIT = new RpcMethod("Task", "requestSplit");

    /** Adds restored splits back to a source enumerator. */
    public static final RpcMethod RESTORED_SPLIT = new RpcMethod("Task", "restoredSplit");

    /** Registers a sink writer with its aggregated committer. */
    public static final RpcMethod SINK_REGISTER = new RpcMethod("Task", "sinkRegister");

    /** Registers a source reader with its split enumerator. */
    public static final RpcMethod SOURCE_REGISTER = new RpcMethod("Task", "sourceRegister");

    /** Asks a worker to clean the task logs of a finished job. */
    public static final RpcMethod CLEAN_LOG = new RpcMethod("Task", "cleanLog");

    /** Asks a worker to start the call of a task. */
    public static final RpcMethod NOTIFY_TASK_START = new RpcMethod("Task", "notifyTaskStart");

    /** Sends a connector jar to a worker that runs a task needing it. */
    public static final RpcMethod SEND_CONNECTOR_JAR = new RpcMethod("Task", "sendConnectorJar");

    /** Restores the checkpoint state of a task on the worker that runs it. */
    public static final RpcMethod NOTIFY_TASK_RESTORE = new RpcMethod("Task", "notifyTaskRestore");

    /** Removes a connector jar from a worker that no longer runs a task needing it. */
    public static final RpcMethod DELETE_CONNECTOR_JAR =
            new RpcMethod("Task", "deleteConnectorJar");

    /**
     * Deploys a task group to the worker that owns the target slot.
     *
     * <p>The request carries the task payloads as opaque bytes, so the transport never has to know
     * how the active control plane serializes connector objects.
     */
    public static final RpcMethod DEPLOY_TASK = new RpcMethod("Task", "deployTask");

    /** Asks a node for the metrics of the running jobs it hosts. */
    public static final RpcMethod COLLECT_JOB_METRICS = new RpcMethod("Task", "collectJobMetrics");

    /** Asks a node for the metrics of the given task groups. */
    public static final RpcMethod COLLECT_TASK_GROUP_METRICS =
            new RpcMethod("Task", "collectTaskGroupMetrics");

    private static final int MAGIC = 0x53545431;
    private static final int FORMAT_VERSION = 1;

    private TaskRpc() {}

    /**
     * Encodes a task-group check for the given location, carrying the caller's tracing context.
     *
     * @param location task group to check
     * @return frame bytes
     */
    public static byte[] encodeTaskGroupExecutingRequest(TaskGroupLocation location) {
        MDCContext context = MDCContext.current();
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(location.getJobId());
                    out.writeInt(location.getPipelineId());
                    out.writeLong(location.getTaskGroupId());
                    writeString(out, context.toString());
                });
    }

    /**
     * Decodes a task-group check.
     *
     * @param payload frame bytes produced by {@link #encodeTaskGroupExecutingRequest}
     * @return the task group to check and the caller's tracing context
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static TaskGroupExecutingRequest decodeTaskGroupExecutingRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskGroupLocation location =
                            new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong());
                    String context = readString(in);
                    return new TaskGroupExecutingRequest(
                            location, context == null ? null : MDCContext.valueOf(context));
                });
    }

    /**
     * Encodes a boolean answer.
     *
     * @param value answer
     * @return frame bytes
     */
    public static byte[] encodeBooleanResponse(boolean value) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeBoolean(value);
                });
    }

    /**
     * Decodes a boolean answer.
     *
     * @param payload frame bytes produced by {@link #encodeBooleanResponse}
     * @return answer
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static boolean decodeBooleanResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return in.readBoolean();
                });
    }

    /**
     * Encodes a task status update, carrying the caller's tracing context.
     *
     * @param state state the task group reached
     * @return frame bytes
     */
    public static byte[] encodeTaskStatusUpdateRequest(TaskExecutionState state) {
        MDCContext context = MDCContext.current();
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskGroupLocation(out, state.getTaskGroupLocation());
                    out.writeInt(state.getExecutionState().ordinal());
                    writeString(out, state.getThrowableMsg());
                    writeString(out, context.toString());
                });
    }

    /**
     * Decodes a task status update.
     *
     * @param payload frame bytes produced by {@link #encodeTaskStatusUpdateRequest}
     * @return the reported state and the caller's tracing context
     * @throws ClusterException when the frame is malformed, of another version or reports an
     *     unknown execution state
     */
    public static TaskStatusUpdateRequest decodeTaskStatusUpdateRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskGroupLocation location = readTaskGroupLocation(in);
                    ExecutionState[] states = ExecutionState.values();
                    int ordinal = in.readInt();
                    if (ordinal < 0 || ordinal >= states.length) {
                        throw new ClusterException("Unknown execution state ordinal " + ordinal);
                    }
                    String throwableMsg = readString(in);
                    String context = readString(in);
                    return new TaskStatusUpdateRequest(
                            new TaskExecutionState(location, states[ordinal], throwableMsg),
                            context == null ? null : MDCContext.valueOf(context));
                });
    }

    /**
     * Encodes an empty answer that only confirms the call succeeded.
     *
     * @return frame bytes
     */
    public static byte[] encodeEmptyResponse() {
        return toBytes(TaskRpc::writeHeader);
    }

    /**
     * Decodes an empty answer.
     *
     * @param payload frame bytes produced by {@link #encodeEmptyResponse}
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static void decodeEmptyResponse(byte[] payload) {
        fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return null;
                });
    }

    /**
     * Encodes a request that names one task group, carrying the caller's tracing context.
     *
     * @param location task group the request applies to
     * @return frame bytes
     */
    public static byte[] encodeTaskGroupRequest(TaskGroupLocation location) {
        MDCContext context = MDCContext.current();
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskGroupLocation(out, location);
                    writeString(out, context.toString());
                });
    }

    /**
     * Decodes a request that names one task group.
     *
     * @param payload frame bytes produced by {@link #encodeTaskGroupRequest}
     * @return the task group and the caller's tracing context
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static TaskGroupRequest decodeTaskGroupRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskGroupLocation location = readTaskGroupLocation(in);
                    String context = readString(in);
                    return new TaskGroupRequest(
                            location, context == null ? null : MDCContext.valueOf(context));
                });
    }

    /**
     * Encodes a request that names one task.
     *
     * @param location task to address
     * @return frame bytes
     */
    public static byte[] encodeTaskLocationRequest(TaskLocation location) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, location);
                });
    }

    /**
     * Decodes a request that names one task.
     *
     * @param payload frame bytes produced by {@link #encodeTaskLocationRequest}
     * @return task to address
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static TaskLocation decodeTaskLocationRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return readTaskLocation(in);
                });
    }

    /**
     * Encodes a request that restores checkpoint state on one task.
     *
     * @param location task to restore
     * @param states checkpoint state of the task actions
     * @return frame bytes
     */
    public static byte[] encodeTaskRestoreRequest(
            TaskLocation location, List<ActionSubtaskState> states) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, location);
                    if (states == null) {
                        out.writeInt(-1);
                        return;
                    }
                    out.writeInt(states.size());
                    for (ActionSubtaskState state : states) {
                        writeActionSubtaskState(out, state);
                    }
                });
    }

    /**
     * Decodes a request that restores checkpoint state on one task.
     *
     * @param payload frame bytes produced by {@link #encodeTaskRestoreRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static TaskRestoreRequest decodeTaskRestoreRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation location = readTaskLocation(in);
                    int size = in.readInt();
                    List<ActionSubtaskState> states = null;
                    if (size >= 0) {
                        states = new ArrayList<>(size);
                        for (int i = 0; i < size; i++) {
                            states.add(readActionSubtaskState(in));
                        }
                    }
                    return new TaskRestoreRequest(location, states);
                });
    }

    /**
     * Encodes a connector jar together with the identity it is stored under.
     *
     * @param connectorJar jar contents
     * @param identifier storage identity of the jar
     * @return frame bytes
     */
    public static byte[] encodeConnectorJarRequest(
            ConnectorJar connectorJar, ConnectorJarIdentifier identifier) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeBytes(out, connectorJar.getConnectorJarID());
                    out.writeInt(connectorJar.getType().ordinal());
                    writeBytes(out, connectorJar.getData());
                    writeString(out, connectorJar.getFileName());
                    writeConnectorJarIdentifier(out, identifier);
                });
    }

    /**
     * Decodes a connector jar together with the identity it is stored under.
     *
     * @param payload frame bytes produced by {@link #encodeConnectorJarRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed, of another version or names an unknown
     *     jar type
     */
    public static ConnectorJarRequest decodeConnectorJarRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    byte[] jarId = readBytes(in);
                    ConnectorJarType[] types = ConnectorJarType.values();
                    int typeOrdinal = in.readInt();
                    if (typeOrdinal < 0 || typeOrdinal >= types.length) {
                        throw new ClusterException(
                                "Unknown connector jar type ordinal " + typeOrdinal);
                    }
                    byte[] data = readBytes(in);
                    String fileName = readString(in);
                    ConnectorJar jar =
                            jarId == null
                                    ? ConnectorJar.createConnectorJar(
                                            types[typeOrdinal], data, fileName)
                                    : ConnectorJar.createConnectorJar(
                                            jarId, types[typeOrdinal], data, fileName);
                    return new ConnectorJarRequest(jar, readConnectorJarIdentifier(in));
                });
    }

    /**
     * Encodes the identity of a connector jar to delete.
     *
     * @param identifier identity of the jar
     * @return frame bytes
     */
    public static byte[] encodeDeleteConnectorJarRequest(ConnectorJarIdentifier identifier) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeConnectorJarIdentifier(out, identifier);
                });
    }

    /**
     * Decodes the identity of a connector jar to delete.
     *
     * @param payload frame bytes produced by {@link #encodeDeleteConnectorJarRequest}
     * @return identity of the jar
     * @throws ClusterException when the frame is malformed, of another version or names an unknown
     *     jar type
     */
    public static ConnectorJarIdentifier decodeDeleteConnectorJarRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return readConnectorJarIdentifier(in);
                });
    }

    /**
     * Encodes a request that carries a job identity.
     *
     * @param jobId job identity
     * @return frame bytes
     */
    public static byte[] encodeJobIdRequest(long jobId) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(jobId);
                });
    }

    /**
     * Decodes a request that carries a job identity.
     *
     * @param payload frame bytes produced by {@link #encodeJobIdRequest}
     * @return job identity
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static long decodeJobIdRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return in.readLong();
                });
    }

    /**
     * Encodes a request that names the current reader and the enumerator it reports to.
     *
     * @param currentTask reader that reached the end of its splits
     * @param enumeratorTask enumerator to notify
     * @return frame bytes
     */
    public static byte[] encodeSourceNoMoreElementRequest(
            TaskLocation currentTask, TaskLocation enumeratorTask) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, currentTask);
                    writeTaskLocation(out, enumeratorTask);
                });
    }

    /**
     * Decodes a request that names the current reader and the enumerator it reports to.
     *
     * @param payload frame bytes produced by {@link #encodeSourceNoMoreElementRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static SourceNoMoreElementRequest decodeSourceNoMoreElementRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return new SourceNoMoreElementRequest(
                            readTaskLocation(in), readTaskLocation(in));
                });
    }

    /**
     * Encodes a source event delivery.
     *
     * @param targetTask task that receives the event
     * @param currentTask task that sent the event
     * @param sourceEvent serialized {@code SourceEvent}
     * @return frame bytes
     */
    public static byte[] encodeSourceEventRequest(
            TaskLocation targetTask, TaskLocation currentTask, byte[] sourceEvent) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, targetTask);
                    writeTaskLocation(out, currentTask);
                    writeBytes(out, sourceEvent);
                });
    }

    /**
     * Decodes a source event delivery.
     *
     * @param payload frame bytes produced by {@link #encodeSourceEventRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static SourceEventRequest decodeSourceEventRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation target = readTaskLocation(in);
                    TaskLocation current = readTaskLocation(in);
                    return new SourceEventRequest(target, current, readBytes(in));
                });
    }

    /**
     * Encodes a split assignment for one reader.
     *
     * @param taskLocation reader that receives the splits
     * @param splits serialized source splits
     * @return frame bytes
     */
    public static byte[] encodeSplitAssignmentRequest(
            TaskLocation taskLocation, List<byte[]> splits) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, taskLocation);
                    writeByteList(out, splits);
                });
    }

    /**
     * Decodes a split assignment.
     *
     * @param payload frame bytes produced by {@link #encodeSplitAssignmentRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static SplitAssignmentRequest decodeSplitAssignmentRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation location = readTaskLocation(in);
                    return new SplitAssignmentRequest(location, readByteList(in));
                });
    }

    /**
     * Encodes a split request of a reader to its enumerator.
     *
     * @param taskLocation reader that requests splits
     * @param enumeratorTask enumerator to ask
     * @return frame bytes
     */
    public static byte[] encodeRequestSplitRequest(
            TaskLocation taskLocation, TaskLocation enumeratorTask) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, taskLocation);
                    writeTaskLocation(out, enumeratorTask);
                });
    }

    /**
     * Decodes a split request of a reader.
     *
     * @param payload frame bytes produced by {@link #encodeRequestSplitRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static RequestSplitRequest decodeRequestSplitRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation taskLocation = readTaskLocation(in);
                    return new RequestSplitRequest(taskLocation, readTaskLocation(in));
                });
    }

    /**
     * Encodes restored splits for one subtask of an enumerator.
     *
     * @param enumeratorTask enumerator that receives the splits
     * @param splits serialized source splits
     * @param subtaskIndex subtask the splits belong to
     * @return frame bytes
     */
    public static byte[] encodeRestoredSplitRequest(
            TaskLocation enumeratorTask, List<byte[]> splits, int subtaskIndex) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, enumeratorTask);
                    writeByteList(out, splits);
                    out.writeInt(subtaskIndex);
                });
    }

    /**
     * Decodes restored splits of one subtask.
     *
     * @param payload frame bytes produced by {@link #encodeRestoredSplitRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static RestoredSplitRequest decodeRestoredSplitRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation location = readTaskLocation(in);
                    List<byte[]> splits = readByteList(in);
                    return new RestoredSplitRequest(location, splits, in.readInt());
                });
    }

    /**
     * Encodes a sink writer registration.
     *
     * @param writerTask writer that registers
     * @param committerTask aggregated committer to register with
     * @param callerAddress member that runs the writer
     * @return frame bytes
     */
    public static byte[] encodeSinkRegisterRequest(
            TaskLocation writerTask, TaskLocation committerTask, Address callerAddress) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, writerTask);
                    writeTaskLocation(out, committerTask);
                    writeAddress(out, callerAddress);
                });
    }

    /**
     * Decodes a sink writer registration.
     *
     * @param payload frame bytes produced by {@link #encodeSinkRegisterRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static SinkRegisterRequest decodeSinkRegisterRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation writer = readTaskLocation(in);
                    TaskLocation committer = readTaskLocation(in);
                    return new SinkRegisterRequest(writer, committer, readAddress(in));
                });
    }

    /**
     * Encodes a source reader registration.
     *
     * @param readerTask reader that registers
     * @param enumeratorTask enumerator to register with
     * @param callerAddress member that runs the reader
     * @return frame bytes
     */
    public static byte[] encodeSourceRegisterRequest(
            TaskLocation readerTask, TaskLocation enumeratorTask, Address callerAddress) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeTaskLocation(out, readerTask);
                    writeTaskLocation(out, enumeratorTask);
                    writeAddress(out, callerAddress);
                });
    }

    /**
     * Decodes a source reader registration.
     *
     * @param payload frame bytes produced by {@link #encodeSourceRegisterRequest}
     * @return decoded request
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static SourceRegisterRequest decodeSourceRegisterRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    TaskLocation reader = readTaskLocation(in);
                    TaskLocation enumerator = readTaskLocation(in);
                    return new SourceRegisterRequest(reader, enumerator, readAddress(in));
                });
    }

    /**
     * Encodes the member address of a task group. A {@code null} address is encoded as absent.
     *
     * @param address member that runs the task group, or {@code null} when nobody does
     * @return frame bytes
     */
    public static byte[] encodeAddressResponse(Address address) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeAddress(out, address);
                });
    }

    /**
     * Decodes the member address of a task group.
     *
     * @param payload frame bytes produced by {@link #encodeAddressResponse}
     * @return member that runs the task group, or {@code null} when nobody does
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static Address decodeAddressResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return readAddress(in);
                });
    }

    /** Decoded request that restores checkpoint state on one task. */
    public static final class TaskRestoreRequest {

        private final TaskLocation taskLocation;
        private final List<ActionSubtaskState> states;

        private TaskRestoreRequest(TaskLocation taskLocation, List<ActionSubtaskState> states) {
            this.taskLocation = taskLocation;
            this.states = states;
        }

        /**
         * Returns the task to restore.
         *
         * @return task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the checkpoint state of the task actions.
         *
         * @return action subtask states
         */
        public List<ActionSubtaskState> getStates() {
            return states;
        }
    }

    /** Decoded request that carries a connector jar and its storage identity. */
    public static final class ConnectorJarRequest {

        private final ConnectorJar connectorJar;
        private final ConnectorJarIdentifier identifier;

        private ConnectorJarRequest(ConnectorJar connectorJar, ConnectorJarIdentifier identifier) {
            this.connectorJar = connectorJar;
            this.identifier = identifier;
        }

        /**
         * Returns the jar contents.
         *
         * @return connector jar
         */
        public ConnectorJar getConnectorJar() {
            return connectorJar;
        }

        /**
         * Returns the storage identity of the jar.
         *
         * @return connector jar identifier
         */
        public ConnectorJarIdentifier getIdentifier() {
            return identifier;
        }
    }

    /** Decoded request that carries a reader and its enumerator. */
    public static final class SourceNoMoreElementRequest {

        private final TaskLocation currentTask;
        private final TaskLocation enumeratorTask;

        private SourceNoMoreElementRequest(TaskLocation currentTask, TaskLocation enumeratorTask) {
            this.currentTask = currentTask;
            this.enumeratorTask = enumeratorTask;
        }

        /**
         * Returns the reader that reached the end of its splits.
         *
         * @return reader task location
         */
        public TaskLocation getCurrentTask() {
            return currentTask;
        }

        /**
         * Returns the enumerator to notify.
         *
         * @return enumerator task location
         */
        public TaskLocation getEnumeratorTask() {
            return enumeratorTask;
        }
    }

    /** Decoded source event delivery. */
    public static final class SourceEventRequest {

        private final TaskLocation taskLocation;
        private final TaskLocation currentTaskLocation;
        private final byte[] sourceEvent;

        private SourceEventRequest(
                TaskLocation taskLocation, TaskLocation currentTaskLocation, byte[] sourceEvent) {
            this.taskLocation = taskLocation;
            this.currentTaskLocation = currentTaskLocation;
            this.sourceEvent = sourceEvent;
        }

        /**
         * Returns the task that receives the event.
         *
         * @return target task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the task that sent the event.
         *
         * @return sender task location
         */
        public TaskLocation getCurrentTaskLocation() {
            return currentTaskLocation;
        }

        /**
         * Returns the serialized source event.
         *
         * @return serialized {@code SourceEvent}
         */
        public byte[] getSourceEvent() {
            return sourceEvent;
        }
    }

    /** Decoded split assignment of one reader. */
    public static final class SplitAssignmentRequest {

        private final TaskLocation taskLocation;
        private final List<byte[]> splits;

        private SplitAssignmentRequest(TaskLocation taskLocation, List<byte[]> splits) {
            this.taskLocation = taskLocation;
            this.splits = splits;
        }

        /**
         * Returns the reader that receives the splits.
         *
         * @return reader task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the serialized source splits.
         *
         * @return serialized splits
         */
        public List<byte[]> getSplits() {
            return splits;
        }
    }

    /** Decoded split request of one reader. */
    public static final class RequestSplitRequest {

        private final TaskLocation taskLocation;
        private final TaskLocation enumeratorTask;

        private RequestSplitRequest(TaskLocation taskLocation, TaskLocation enumeratorTask) {
            this.taskLocation = taskLocation;
            this.enumeratorTask = enumeratorTask;
        }

        /**
         * Returns the reader that requests splits.
         *
         * @return reader task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the enumerator to ask.
         *
         * @return enumerator task location
         */
        public TaskLocation getEnumeratorTask() {
            return enumeratorTask;
        }
    }

    /** Decoded restored splits of one subtask. */
    public static final class RestoredSplitRequest {

        private final TaskLocation taskLocation;
        private final List<byte[]> splits;
        private final int subtaskIndex;

        private RestoredSplitRequest(
                TaskLocation taskLocation, List<byte[]> splits, int subtaskIndex) {
            this.taskLocation = taskLocation;
            this.splits = splits;
            this.subtaskIndex = subtaskIndex;
        }

        /**
         * Returns the enumerator that receives the splits.
         *
         * @return enumerator task location
         */
        public TaskLocation getTaskLocation() {
            return taskLocation;
        }

        /**
         * Returns the serialized source splits.
         *
         * @return serialized splits
         */
        public List<byte[]> getSplits() {
            return splits;
        }

        /**
         * Returns the subtask the splits belong to.
         *
         * @return subtask index
         */
        public int getSubtaskIndex() {
            return subtaskIndex;
        }
    }

    /** Decoded sink writer registration. */
    public static final class SinkRegisterRequest {

        private final TaskLocation writerTask;
        private final TaskLocation committerTask;
        private final Address callerAddress;

        private SinkRegisterRequest(
                TaskLocation writerTask, TaskLocation committerTask, Address callerAddress) {
            this.writerTask = writerTask;
            this.committerTask = committerTask;
            this.callerAddress = callerAddress;
        }

        /**
         * Returns the writer that registers.
         *
         * @return writer task location
         */
        public TaskLocation getWriterTask() {
            return writerTask;
        }

        /**
         * Returns the aggregated committer to register with.
         *
         * @return committer task location
         */
        public TaskLocation getCommitterTask() {
            return committerTask;
        }

        /**
         * Returns the member that runs the writer.
         *
         * @return caller address
         */
        public Address getCallerAddress() {
            return callerAddress;
        }
    }

    /** Decoded source reader registration. */
    public static final class SourceRegisterRequest {

        private final TaskLocation readerTask;
        private final TaskLocation enumeratorTask;
        private final Address callerAddress;

        private SourceRegisterRequest(
                TaskLocation readerTask, TaskLocation enumeratorTask, Address callerAddress) {
            this.readerTask = readerTask;
            this.enumeratorTask = enumeratorTask;
            this.callerAddress = callerAddress;
        }

        /**
         * Returns the reader that registers.
         *
         * @return reader task location
         */
        public TaskLocation getReaderTask() {
            return readerTask;
        }

        /**
         * Returns the enumerator to register with.
         *
         * @return enumerator task location
         */
        public TaskLocation getEnumeratorTask() {
            return enumeratorTask;
        }

        /**
         * Returns the member that runs the reader.
         *
         * @return caller address
         */
        public Address getCallerAddress() {
            return callerAddress;
        }
    }

    /** Decoded request for one task group. */
    public static final class TaskGroupRequest {

        private final TaskGroupLocation location;
        private final MDCContext context;

        private TaskGroupRequest(TaskGroupLocation location, MDCContext context) {
            this.location = location;
            this.context = context;
        }

        /**
         * Returns the task group the request applies to.
         *
         * @return task group location
         */
        public TaskGroupLocation getLocation() {
            return location;
        }

        /**
         * Returns the tracing context of the caller, or {@code null} when none was sent.
         *
         * @return tracing context
         */
        public MDCContext getContext() {
            return context;
        }
    }

    /** Decoded task status update. */
    public static final class TaskStatusUpdateRequest {

        private final TaskExecutionState state;
        private final MDCContext context;

        private TaskStatusUpdateRequest(TaskExecutionState state, MDCContext context) {
            this.state = state;
            this.context = context;
        }

        /**
         * Returns the reported state.
         *
         * @return task execution state
         */
        public TaskExecutionState getState() {
            return state;
        }

        /**
         * Returns the tracing context of the caller, or {@code null} when none was sent.
         *
         * @return tracing context
         */
        public MDCContext getContext() {
            return context;
        }
    }

    /** Decoded task-group check. */
    public static final class TaskGroupExecutingRequest {

        private final TaskGroupLocation location;
        private final MDCContext context;

        private TaskGroupExecutingRequest(TaskGroupLocation location, MDCContext context) {
            this.location = location;
            this.context = context;
        }

        /**
         * Returns the task group to check.
         *
         * @return task group location
         */
        public TaskGroupLocation getLocation() {
            return location;
        }

        /**
         * Returns the tracing context of the caller, or {@code null} when none was sent.
         *
         * @return tracing context
         */
        public MDCContext getContext() {
            return context;
        }
    }

    /**
     * Encodes a task-group deployment.
     *
     * @param group task group to deploy
     * @param slotProfile slot the coordinator scheduled the deployment on
     * @return frame bytes
     */
    public static byte[] encodeDeployTaskRequest(
            TaskGroupImmutableInformation group, SlotProfile slotProfile) {
        MDCContext context = MDCContext.current();
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeLong(group.getJobId());
                    out.writeLong(group.getExecutionId());
                    out.writeInt(group.getTaskGroupType().ordinal());
                    writeTaskGroupLocation(out, group.getTaskGroupLocation());
                    writeString(out, group.getTaskGroupName());
                    out.writeInt(group.getTasksData().size());
                    for (byte[] taskData : group.getTasksData()) {
                        writeBytes(out, taskData);
                    }
                    out.writeInt(group.getJars().size());
                    for (Set<URL> taskJars : group.getJars()) {
                        out.writeInt(taskJars.size());
                        for (URL jar : taskJars) {
                            writeString(out, jar.toExternalForm());
                        }
                    }
                    out.writeInt(group.getConnectorJarIdentifiers().size());
                    for (Set<ConnectorJarIdentifier> identifiers :
                            group.getConnectorJarIdentifiers()) {
                        out.writeInt(identifiers.size());
                        for (ConnectorJarIdentifier identifier : identifiers) {
                            writeConnectorJarIdentifier(out, identifier);
                        }
                    }
                    writeAddress(out, slotProfile.getWorker());
                    out.writeInt(slotProfile.getSlotID());
                    writeString(out, context.toString());
                });
    }

    /**
     * Decodes a task-group deployment.
     *
     * @param payload frame bytes produced by {@link #encodeDeployTaskRequest}
     * @return the task group, the slot it targets and the caller's tracing context
     * @throws ClusterException when the frame is malformed, of another version or names an unknown
     *     task group type
     */
    public static DeployTaskRequest decodeDeployTaskRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    long jobId = in.readLong();
                    long executionId = in.readLong();
                    int typeOrdinal = in.readInt();
                    if (typeOrdinal < 0 || typeOrdinal >= TaskGroupType.values().length) {
                        throw new ClusterException(
                                "Task deployment names an unknown task group type: " + typeOrdinal);
                    }
                    TaskGroupType taskGroupType = TaskGroupType.values()[typeOrdinal];
                    TaskGroupLocation location = readTaskGroupLocation(in);
                    String taskGroupName = readString(in);
                    int taskCount = in.readInt();
                    List<byte[]> tasksData = new ArrayList<>(Math.max(taskCount, 0));
                    for (int i = 0; i < taskCount; i++) {
                        tasksData.add(readBytes(in));
                    }
                    int jarGroupCount = in.readInt();
                    List<Set<URL>> jars = new ArrayList<>(Math.max(jarGroupCount, 0));
                    for (int i = 0; i < jarGroupCount; i++) {
                        int jarCount = in.readInt();
                        Set<URL> taskJars = new HashSet<>(Math.max(jarCount, 0));
                        for (int j = 0; j < jarCount; j++) {
                            taskJars.add(new URL(readString(in)));
                        }
                        jars.add(taskJars);
                    }
                    int identifierGroupCount = in.readInt();
                    List<Set<ConnectorJarIdentifier>> connectorJarIdentifiers =
                            new ArrayList<>(Math.max(identifierGroupCount, 0));
                    for (int i = 0; i < identifierGroupCount; i++) {
                        int identifierCount = in.readInt();
                        Set<ConnectorJarIdentifier> identifiers =
                                new HashSet<>(Math.max(identifierCount, 0));
                        for (int j = 0; j < identifierCount; j++) {
                            identifiers.add(readConnectorJarIdentifier(in));
                        }
                        connectorJarIdentifiers.add(identifiers);
                    }
                    Address worker = readAddress(in);
                    int slotId = in.readInt();
                    String context = readString(in);
                    TaskGroupImmutableInformation group =
                            new TaskGroupImmutableInformation(
                                    jobId,
                                    executionId,
                                    taskGroupType,
                                    location,
                                    taskGroupName,
                                    tasksData,
                                    jars,
                                    connectorJarIdentifiers);
                    return new DeployTaskRequest(
                            group,
                            worker,
                            slotId,
                            context == null ? null : MDCContext.valueOf(context));
                });
    }

    /**
     * Encodes the outcome of a deployment.
     *
     * @param state outcome reported by the worker
     * @return frame bytes
     */
    public static byte[] encodeTaskDeployStateResponse(TaskDeployState state) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeBoolean(state.isSuccess());
                    writeString(out, state.getThrowableMsg());
                });
    }

    /**
     * Decodes the outcome of a deployment.
     *
     * @param payload frame bytes produced by {@link #encodeTaskDeployStateResponse}
     * @return the reported outcome
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static TaskDeployState decodeTaskDeployStateResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return new TaskDeployState(in.readBoolean(), readString(in));
                });
    }

    /**
     * Encodes a request for the metrics of the running jobs.
     *
     * @param runningJobIds jobs to collect
     * @param metricNamePrefixes optional metric name prefixes; {@code null} keeps every metric
     * @return frame bytes
     */
    public static byte[] encodeCollectJobMetricsRequest(
            Set<Long> runningJobIds, String[] metricNamePrefixes) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeInt(runningJobIds.size());
                    for (Long jobId : runningJobIds) {
                        out.writeLong(jobId);
                    }
                    if (metricNamePrefixes == null) {
                        out.writeInt(-1);
                        return;
                    }
                    out.writeInt(metricNamePrefixes.length);
                    for (String prefix : metricNamePrefixes) {
                        writeString(out, prefix);
                    }
                });
    }

    /**
     * Decodes a request for the metrics of the running jobs.
     *
     * @param payload frame bytes produced by {@link #encodeCollectJobMetricsRequest}
     * @return the jobs and the optional metric name prefixes
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static CollectJobMetricsRequest decodeCollectJobMetricsRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    int jobCount = in.readInt();
                    Set<Long> runningJobIds = new HashSet<>(Math.max(jobCount, 0));
                    for (int i = 0; i < jobCount; i++) {
                        runningJobIds.add(in.readLong());
                    }
                    int prefixCount = in.readInt();
                    String[] prefixes = null;
                    if (prefixCount >= 0) {
                        prefixes = new String[prefixCount];
                        for (int i = 0; i < prefixCount; i++) {
                            prefixes[i] = readString(in);
                        }
                    }
                    return new CollectJobMetricsRequest(runningJobIds, prefixes);
                });
    }

    /**
     * Encodes a request for the metrics of the given task groups.
     *
     * @param taskGroupLocations task groups to collect
     * @return frame bytes
     */
    public static byte[] encodeCollectTaskGroupMetricsRequest(
            List<TaskGroupLocation> taskGroupLocations) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    out.writeInt(taskGroupLocations.size());
                    for (TaskGroupLocation location : taskGroupLocations) {
                        writeTaskGroupLocation(out, location);
                    }
                });
    }

    /**
     * Decodes a request for the metrics of the given task groups.
     *
     * @param payload frame bytes produced by {@link #encodeCollectTaskGroupMetricsRequest}
     * @return the task groups to collect
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static List<TaskGroupLocation> decodeCollectTaskGroupMetricsRequest(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    int count = in.readInt();
                    List<TaskGroupLocation> locations = new ArrayList<>(Math.max(count, 0));
                    for (int i = 0; i < count; i++) {
                        locations.add(readTaskGroupLocation(in));
                    }
                    return locations;
                });
    }

    /**
     * Encodes a metrics collection result.
     *
     * @param metrics compressed metrics collected by the node
     * @return frame bytes
     */
    public static byte[] encodeRawJobMetricsResponse(RawJobMetrics metrics) {
        return toBytes(
                out -> {
                    writeHeader(out);
                    writeBytes(out, metrics.getBlob());
                });
    }

    /**
     * Decodes a metrics collection result.
     *
     * @param payload frame bytes produced by {@link #encodeRawJobMetricsResponse}
     * @return the compressed metrics
     * @throws ClusterException when the frame is malformed or of another version
     */
    public static RawJobMetrics decodeRawJobMetricsResponse(byte[] payload) {
        return fromBytes(
                payload,
                in -> {
                    readHeader(in);
                    return RawJobMetrics.of(readBytes(in));
                });
    }

    /** Decoded request for the metrics of the running jobs. */
    public static final class CollectJobMetricsRequest {

        private final Set<Long> runningJobIds;
        private final String[] metricNamePrefixes;

        private CollectJobMetricsRequest(Set<Long> runningJobIds, String[] metricNamePrefixes) {
            this.runningJobIds = runningJobIds;
            this.metricNamePrefixes = metricNamePrefixes;
        }

        /**
         * Returns the jobs to collect.
         *
         * @return job ids
         */
        public Set<Long> getRunningJobIds() {
            return runningJobIds;
        }

        /**
         * Returns the optional metric name prefixes.
         *
         * @return prefixes, or {@code null} when every metric is requested
         */
        public String[] getMetricNamePrefixes() {
            return metricNamePrefixes;
        }
    }

    /** Decoded task-group deployment. */
    public static final class DeployTaskRequest {

        private final TaskGroupImmutableInformation group;
        private final Address worker;
        private final int slotId;
        private final MDCContext context;

        private DeployTaskRequest(
                TaskGroupImmutableInformation group,
                Address worker,
                int slotId,
                MDCContext context) {
            this.group = group;
            this.worker = worker;
            this.slotId = slotId;
            this.context = context;
        }

        /**
         * Returns the task group to deploy.
         *
         * @return task group
         */
        public TaskGroupImmutableInformation getGroup() {
            return group;
        }

        /**
         * Returns the worker that owns the target slot.
         *
         * @return worker address
         */
        public Address getWorker() {
            return worker;
        }

        /**
         * Returns the slot the coordinator scheduled the deployment on.
         *
         * @return slot id
         */
        public int getSlotId() {
            return slotId;
        }

        /**
         * Returns the tracing context of the caller, or {@code null} when none was sent.
         *
         * @return tracing context
         */
        public MDCContext getContext() {
            return context;
        }
    }

    private static void writeHeader(DataOutputStream out) throws IOException {
        out.writeInt(MAGIC);
        out.writeByte(FORMAT_VERSION);
    }

    private static void readHeader(DataInputStream in) throws IOException {
        int magic = in.readInt();
        if (magic != MAGIC) {
            throw new ClusterException(
                    "Not a SeaTunnel task frame: expected magic 0x"
                            + Integer.toHexString(MAGIC)
                            + " but found 0x"
                            + Integer.toHexString(magic));
        }
        int version = in.readByte() & 0xFF;
        if (version != FORMAT_VERSION) {
            throw new ClusterException(
                    "Unsupported task frame version "
                            + version
                            + "; this node speaks version "
                            + FORMAT_VERSION);
        }
    }

    private static void writeTaskLocation(DataOutputStream out, TaskLocation location)
            throws IOException {
        writeTaskGroupLocation(out, location.getTaskGroupLocation());
        out.writeLong(location.getTaskID());
        out.writeInt(location.getTaskIndex());
    }

    private static TaskLocation readTaskLocation(DataInputStream in) throws IOException {
        TaskGroupLocation group = new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong());
        long taskId = in.readLong();
        int index = in.readInt();
        TaskLocation location = new TaskLocation();
        location.setTaskGroupLocation(group);
        location.setTaskID(taskId);
        location.setTaskIndex(index);
        return location;
    }

    private static void writeActionSubtaskState(DataOutputStream out, ActionSubtaskState state)
            throws IOException {
        writeString(out, state.getStateKey() == null ? null : state.getStateKey().getName());
        out.writeInt(state.getIndex());
        List<byte[]> states = state.getState();
        if (states == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(states.size());
        for (byte[] value : states) {
            writeBytes(out, value);
        }
    }

    private static ActionSubtaskState readActionSubtaskState(DataInputStream in)
            throws IOException {
        String keyName = readString(in);
        int index = in.readInt();
        int size = in.readInt();
        List<byte[]> values = null;
        if (size >= 0) {
            values = new ArrayList<>(size);
            for (int i = 0; i < size; i++) {
                values.add(readBytes(in));
            }
        }
        return new ActionSubtaskState(new ActionStateKey(keyName), index, values);
    }

    private static void writeConnectorJarIdentifier(
            DataOutputStream out, ConnectorJarIdentifier identifier) throws IOException {
        writeBytes(out, identifier.getConnectorJarID());
        out.writeInt(identifier.getType().ordinal());
        writeString(out, identifier.getFileName());
        writeString(out, identifier.getStoragePath());
    }

    private static ConnectorJarIdentifier readConnectorJarIdentifier(DataInputStream in)
            throws IOException {
        byte[] jarId = readBytes(in);
        ConnectorJarType[] types = ConnectorJarType.values();
        int typeOrdinal = in.readInt();
        if (typeOrdinal < 0 || typeOrdinal >= types.length) {
            throw new ClusterException("Unknown connector jar type ordinal " + typeOrdinal);
        }
        return ConnectorJarIdentifier.of(jarId, types[typeOrdinal], readString(in), readString(in));
    }

    private static void writeByteList(DataOutputStream out, List<byte[]> values)
            throws IOException {
        if (values == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(values.size());
        for (byte[] value : values) {
            writeBytes(out, value);
        }
    }

    private static List<byte[]> readByteList(DataInputStream in) throws IOException {
        int count = in.readInt();
        if (count < 0) {
            return Collections.emptyList();
        }
        List<byte[]> values = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            values.add(readBytes(in));
        }
        return values;
    }

    private static void writeBytes(DataOutputStream out, byte[] value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        out.writeInt(value.length);
        out.write(value);
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            return null;
        }
        byte[] value = new byte[length];
        in.readFully(value);
        return value;
    }

    private static void writeAddress(DataOutputStream out, Address address) throws IOException {
        out.writeBoolean(address != null);
        if (address != null) {
            writeString(out, address.getHost());
            out.writeInt(address.getPort());
        }
    }

    private static Address readAddress(DataInputStream in) throws IOException {
        if (!in.readBoolean()) {
            return null;
        }
        return new Address(readString(in), in.readInt());
    }

    private static void writeTaskGroupLocation(DataOutputStream out, TaskGroupLocation location)
            throws IOException {
        out.writeLong(location.getJobId());
        out.writeInt(location.getPipelineId());
        out.writeLong(location.getTaskGroupId());
    }

    private static TaskGroupLocation readTaskGroupLocation(DataInputStream in) throws IOException {
        return new TaskGroupLocation(in.readLong(), in.readInt(), in.readLong());
    }

    private static void writeString(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
            return;
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readString(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            return null;
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static byte[] toBytes(Writer writer) {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream(32);
        try (DataOutputStream out = new DataOutputStream(buffer)) {
            writer.write(out);
        } catch (IOException e) {
            throw new ClusterException("Failed to encode a task frame", e);
        }
        return buffer.toByteArray();
    }

    private static <T> T fromBytes(byte[] payload, Reader<T> reader) {
        if (payload == null) {
            throw new ClusterException("Task frame must not be null");
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload))) {
            return reader.read(in);
        } catch (IOException e) {
            throw new ClusterException("Malformed task frame", e);
        }
    }

    @FunctionalInterface
    private interface Writer {
        void write(DataOutputStream out) throws IOException;
    }

    @FunctionalInterface
    private interface Reader<T> {
        T read(DataInputStream in) throws IOException;
    }
}
