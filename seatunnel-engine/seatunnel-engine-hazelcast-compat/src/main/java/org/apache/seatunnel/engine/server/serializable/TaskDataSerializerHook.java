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

package org.apache.seatunnel.engine.server.serializable;

import org.apache.seatunnel.engine.compat.hazelcast.WireTaskLocation;
import org.apache.seatunnel.engine.compat.hazelcast.WireTaskProgress;
import org.apache.seatunnel.engine.hazelcast.compat.TaskCommandMemberOperation;
import org.apache.seatunnel.engine.hazelcast.compat.TaskGroupMemberOperation;
import org.apache.seatunnel.engine.server.event.JobEventReportOperation;
import org.apache.seatunnel.engine.server.task.TaskGroupImmutableInformation;
import org.apache.seatunnel.engine.server.task.operation.CancelTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.CheckTaskGroupIsExecutingOperation;
import org.apache.seatunnel.engine.server.task.operation.CleanTaskGroupContextOperation;
import org.apache.seatunnel.engine.server.task.operation.DeleteConnectorJarInExecutionNode;
import org.apache.seatunnel.engine.server.task.operation.DeployTaskOperation;
import org.apache.seatunnel.engine.server.task.operation.GetMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupAddressOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.NotifyTaskStatusOperation;
import org.apache.seatunnel.engine.server.task.operation.ReadCoordinatorTaskMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.ReportMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.SendConnectorJarToMemberNodeOperation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.BarrierFlowOperation;
import org.apache.seatunnel.engine.server.task.operation.checkpoint.CloseRequestOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkPrepareCommitOperation;
import org.apache.seatunnel.engine.server.task.operation.sink.SinkRegisterOperation;
import org.apache.seatunnel.engine.server.task.operation.source.AssignSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.CloseIdleReaderOperation;
import org.apache.seatunnel.engine.server.task.operation.source.LastCheckpointNotifyOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RequestSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.RestoredSplitOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceEnumeratorEventOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceNoMoreElementOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceReaderEventOperation;
import org.apache.seatunnel.engine.server.task.operation.source.SourceRegisterOperation;
import org.apache.seatunnel.engine.server.telemetry.log.operation.CleanLogOperation;

import com.hazelcast.internal.serialization.DataSerializerHook;
import com.hazelcast.nio.serialization.DataSerializableFactory;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

public class TaskDataSerializerHook implements DataSerializerHook {

    public static final int SOURCE_REGISTER_TYPE = LegacyTaskTypeIds.SOURCE_REGISTER_TYPE;

    public static final int REQUEST_SPLIT_TYPE = LegacyTaskTypeIds.REQUEST_SPLIT_TYPE;

    public static final int ASSIGN_SPLIT_TYPE = LegacyTaskTypeIds.ASSIGN_SPLIT_TYPE;

    public static final int TASK_GROUP_INFO_TYPE = LegacyTaskTypeIds.TASK_GROUP_INFO_TYPE;

    public static final int SOURCE_UNREGISTER_TYPE = LegacyTaskTypeIds.SOURCE_UNREGISTER_TYPE;

    public static final int GET_TASKGROUP_ADDRESS_TYPE =
            LegacyTaskTypeIds.GET_TASKGROUP_ADDRESS_TYPE;

    public static final int SINK_REGISTER_TYPE = LegacyTaskTypeIds.SINK_REGISTER_TYPE;

    public static final int SINK_PREPARE_COMMIT_TYPE = LegacyTaskTypeIds.SINK_PREPARE_COMMIT_TYPE;

    public static final int TASK_LOCATION_TYPE = LegacyTaskTypeIds.TASK_LOCATION_TYPE;

    public static final int PROGRESS_TYPE = LegacyTaskTypeIds.PROGRESS_TYPE;

    public static final int CLOSE_REQUEST_TYPE = LegacyTaskTypeIds.CLOSE_REQUEST_TYPE;

    public static final int DEPLOY_TASK_OPERATOR = LegacyTaskTypeIds.DEPLOY_TASK_OPERATOR;

    public static final int CANCEL_TASK_OPERATOR = LegacyTaskTypeIds.CANCEL_TASK_OPERATOR;

    public static final int RESTORED_SPLIT_OPERATOR = LegacyTaskTypeIds.RESTORED_SPLIT_OPERATOR;

    public static final int NOTIFY_TASK_STATUS_OPERATOR =
            LegacyTaskTypeIds.NOTIFY_TASK_STATUS_OPERATOR;

    public static final int BARRIER_FLOW_OPERATOR = LegacyTaskTypeIds.BARRIER_FLOW_OPERATOR;

    public static final int LAST_CHECKPOINT_NOTIFY = LegacyTaskTypeIds.LAST_CHECKPOINT_NOTIFY;

    public static final int GET_TASKGROUP_METRICS_OPERATION =
            LegacyTaskTypeIds.GET_TASKGROUP_METRICS_OPERATION;

    public static final int CLEAN_TASKGROUP_CONTEXT_OPERATION =
            LegacyTaskTypeIds.CLEAN_TASKGROUP_CONTEXT_OPERATION;

    public static final int SOURCE_READER_EVENT_OPERATOR =
            LegacyTaskTypeIds.SOURCE_READER_EVENT_OPERATOR;

    public static final int CHECK_TASKGROUP_IS_EXECUTING =
            LegacyTaskTypeIds.CHECK_TASKGROUP_IS_EXECUTING;

    public static final int GET_METRICS_OPERATION = LegacyTaskTypeIds.GET_METRICS_OPERATION;

    public static final int SEND_CONNECTOR_JAR_TO_MEMBER_NODE_OPERATION =
            LegacyTaskTypeIds.SEND_CONNECTOR_JAR_TO_MEMBER_NODE_OPERATION;

    public static final int DELETE_CONNECTOR_JAR_IN_EXECUTION_NODE =
            LegacyTaskTypeIds.DELETE_CONNECTOR_JAR_IN_EXECUTION_NODE;

    public static final int REPORT_JOB_EVENT = LegacyTaskTypeIds.REPORT_JOB_EVENT;

    public static final int CLOSE_READER_OPERATION = LegacyTaskTypeIds.CLOSE_READER_OPERATION;

    public static final int CLEAN_LOG_OPERATION = LegacyTaskTypeIds.CLEAN_LOG_OPERATION;

    public static final int REPORT_METRICS_OPERATION = LegacyTaskTypeIds.REPORT_METRICS_OPERATION;

    public static final int SOURCE_ENUMERATOR_EVENT_TYPE =
            LegacyTaskTypeIds.SOURCE_ENUMERATOR_EVENT_TYPE;

    public static final int FACTORY_ID = LegacyTaskTypeIds.FACTORY_ID;

    @Override
    public int getFactoryId() {
        return FACTORY_ID;
    }

    @Override
    public DataSerializableFactory createFactory() {
        return new Factory();
    }

    private static class Factory implements DataSerializableFactory {

        @Override
        public IdentifiedDataSerializable create(int typeId) {
            switch (typeId) {
                case ReadCoordinatorTaskMetricsOperation.TYPE:
                    return new ReadCoordinatorTaskMetricsOperation();
                case TaskCommandMemberOperation.TYPE:
                    return new TaskCommandMemberOperation();
                case TaskGroupMemberOperation.TYPE:
                    return new TaskGroupMemberOperation();
                case SOURCE_REGISTER_TYPE:
                    return new SourceRegisterOperation();
                case REQUEST_SPLIT_TYPE:
                    return new RequestSplitOperation();
                case ASSIGN_SPLIT_TYPE:
                    return new AssignSplitOperation<>();
                case TASK_GROUP_INFO_TYPE:
                    return new TaskGroupImmutableInformation();
                case SOURCE_UNREGISTER_TYPE:
                    return new SourceNoMoreElementOperation();
                case SINK_REGISTER_TYPE:
                    return new SinkRegisterOperation();
                case SINK_PREPARE_COMMIT_TYPE:
                    return new SinkPrepareCommitOperation();
                case TASK_LOCATION_TYPE:
                    return new WireTaskLocation();
                case PROGRESS_TYPE:
                    return new WireTaskProgress();
                case CLOSE_REQUEST_TYPE:
                    return new CloseRequestOperation();
                case DEPLOY_TASK_OPERATOR:
                    return new DeployTaskOperation();
                case CANCEL_TASK_OPERATOR:
                    return new CancelTaskOperation();
                case GET_TASKGROUP_ADDRESS_TYPE:
                    return new GetTaskGroupAddressOperation();
                case RESTORED_SPLIT_OPERATOR:
                    return new RestoredSplitOperation();
                case NOTIFY_TASK_STATUS_OPERATOR:
                    return new NotifyTaskStatusOperation();
                case BARRIER_FLOW_OPERATOR:
                    return new BarrierFlowOperation();
                case LAST_CHECKPOINT_NOTIFY:
                    return new LastCheckpointNotifyOperation();
                case GET_TASKGROUP_METRICS_OPERATION:
                    return new GetTaskGroupMetricsOperation();
                case CLEAN_TASKGROUP_CONTEXT_OPERATION:
                    return new CleanTaskGroupContextOperation();
                case SOURCE_READER_EVENT_OPERATOR:
                    return new SourceReaderEventOperation();
                case SOURCE_ENUMERATOR_EVENT_TYPE:
                    return new SourceEnumeratorEventOperation();
                case CHECK_TASKGROUP_IS_EXECUTING:
                    return new CheckTaskGroupIsExecutingOperation();
                case GET_METRICS_OPERATION:
                    return new GetMetricsOperation();
                case SEND_CONNECTOR_JAR_TO_MEMBER_NODE_OPERATION:
                    return new SendConnectorJarToMemberNodeOperation();
                case DELETE_CONNECTOR_JAR_IN_EXECUTION_NODE:
                    return new DeleteConnectorJarInExecutionNode();
                case REPORT_JOB_EVENT:
                    return new JobEventReportOperation();
                case CLOSE_READER_OPERATION:
                    return new CloseIdleReaderOperation();
                case CLEAN_LOG_OPERATION:
                    return new CleanLogOperation();
                case REPORT_METRICS_OPERATION:
                    return new ReportMetricsOperation();
                default:
                    throw new IllegalArgumentException("Unknown type id " + typeId);
            }
        }
    }
}
