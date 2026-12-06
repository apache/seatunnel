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

import org.apache.seatunnel.engine.common.serializeable.SeaTunnelFactoryIdConstant;
import org.apache.seatunnel.engine.server.event.JobEventReportOperation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.archive.AcceptTerminalSampleEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.DeleteExecutionReceiptEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.ExecutionReceiptKey;
import org.apache.seatunnel.engine.server.metrics.archive.ExecutionReceiptRecord;
import org.apache.seatunnel.engine.server.metrics.archive.GroupStateEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.GroupStateKey;
import org.apache.seatunnel.engine.server.metrics.archive.GroupStateRecord;
import org.apache.seatunnel.engine.server.metrics.archive.InitExecutionReceiptEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineHistoryEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineHistoryKey;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineHistoryRecord;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineWorkEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineWorkKey;
import org.apache.seatunnel.engine.server.metrics.archive.PipelineWorkRecord;
import org.apache.seatunnel.engine.server.metrics.archive.RunArchiveEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.RunArchiveRecord;
import org.apache.seatunnel.engine.server.metrics.archive.SavepointBaselineEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.SavepointBaselineRecord;
import org.apache.seatunnel.engine.server.metrics.archive.SealExecutionReceiptEntryProcessor;
import org.apache.seatunnel.engine.server.metrics.archive.TaskStatusAckResponse;
import org.apache.seatunnel.engine.server.metrics.archive.TerminalMetricsSummary;
import org.apache.seatunnel.engine.server.task.Progress;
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
import com.hazelcast.internal.serialization.impl.FactoryIdHelper;
import com.hazelcast.nio.serialization.DataSerializableFactory;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

public class TaskDataSerializerHook implements DataSerializerHook {

    public static final int SOURCE_REGISTER_TYPE = 1;

    public static final int REQUEST_SPLIT_TYPE = 2;

    public static final int ASSIGN_SPLIT_TYPE = 3;

    public static final int TASK_GROUP_INFO_TYPE = 4;

    public static final int SOURCE_UNREGISTER_TYPE = 5;

    public static final int GET_TASKGROUP_ADDRESS_TYPE = 6;

    public static final int SINK_REGISTER_TYPE = 7;

    public static final int SINK_PREPARE_COMMIT_TYPE = 8;

    public static final int TASK_LOCATION_TYPE = 9;

    public static final int PROGRESS_TYPE = 10;

    public static final int CLOSE_REQUEST_TYPE = 11;

    public static final int DEPLOY_TASK_OPERATOR = 12;

    public static final int CANCEL_TASK_OPERATOR = 13;

    public static final int RESTORED_SPLIT_OPERATOR = 14;

    public static final int NOTIFY_TASK_STATUS_OPERATOR = 15;

    public static final int BARRIER_FLOW_OPERATOR = 16;

    public static final int LAST_CHECKPOINT_NOTIFY = 17;

    public static final int GET_TASKGROUP_METRICS_OPERATION = 18;

    public static final int CLEAN_TASKGROUP_CONTEXT_OPERATION = 19;

    public static final int SOURCE_READER_EVENT_OPERATOR = 20;

    public static final int CHECK_TASKGROUP_IS_EXECUTING = 21;

    public static final int GET_METRICS_OPERATION = 22;

    public static final int SEND_CONNECTOR_JAR_TO_MEMBER_NODE_OPERATION = 23;

    public static final int DELETE_CONNECTOR_JAR_IN_EXECUTION_NODE = 24;

    public static final int REPORT_JOB_EVENT = 25;

    public static final int CLOSE_READER_OPERATION = 26;

    public static final int CLEAN_LOG_OPERATION = 27;

    public static final int REPORT_METRICS_OPERATION = 28;

    public static final int SOURCE_ENUMERATOR_EVENT_TYPE = 29;

    public static final int TASK_STATUS_ACK_RESPONSE = 30;

    public static final int TERMINAL_METRICS_SUMMARY = 31;

    public static final int EXECUTION_RECEIPT_KEY = 32;

    public static final int EXECUTION_RECEIPT_RECORD = 33;

    public static final int INIT_EXECUTION_RECEIPT_PROCESSOR = 34;

    public static final int ACCEPT_TERMINAL_SAMPLE_PROCESSOR = 35;

    public static final int SEAL_EXECUTION_RECEIPT_PROCESSOR = 36;

    public static final int DELETE_EXECUTION_RECEIPT_PROCESSOR = 37;

    public static final int RUN_ARCHIVE_RECORD = 38;

    public static final int RUN_ARCHIVE_PROCESSOR = 39;

    public static final int GROUP_STATE_KEY = 40;

    public static final int GROUP_STATE_RECORD = 41;

    public static final int GROUP_STATE_PROCESSOR = 42;

    public static final int PIPELINE_WORK_KEY = 43;

    public static final int PIPELINE_HISTORY_KEY = 44;

    public static final int PIPELINE_WORK_RECORD = 45;

    public static final int PIPELINE_WORK_PROCESSOR = 46;

    public static final int PIPELINE_HISTORY_RECORD = 47;

    public static final int PIPELINE_HISTORY_PROCESSOR = 48;

    public static final int SAVEPOINT_BASELINE_RECORD = 49;

    public static final int SAVEPOINT_BASELINE_PROCESSOR = 50;

    public static final int FACTORY_ID =
            FactoryIdHelper.getFactoryId(
                    SeaTunnelFactoryIdConstant.SEATUNNEL_TASK_DATA_SERIALIZER_FACTORY,
                    SeaTunnelFactoryIdConstant.SEATUNNEL_TASK_DATA_SERIALIZER_FACTORY_ID);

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
                    return new TaskLocation();
                case PROGRESS_TYPE:
                    return new Progress();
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
                case TASK_STATUS_ACK_RESPONSE:
                    return new TaskStatusAckResponse();
                case TERMINAL_METRICS_SUMMARY:
                    return new TerminalMetricsSummary();
                case EXECUTION_RECEIPT_KEY:
                    return new ExecutionReceiptKey();
                case EXECUTION_RECEIPT_RECORD:
                    return new ExecutionReceiptRecord();
                case INIT_EXECUTION_RECEIPT_PROCESSOR:
                    return new InitExecutionReceiptEntryProcessor();
                case ACCEPT_TERMINAL_SAMPLE_PROCESSOR:
                    return new AcceptTerminalSampleEntryProcessor();
                case SEAL_EXECUTION_RECEIPT_PROCESSOR:
                    return new SealExecutionReceiptEntryProcessor();
                case DELETE_EXECUTION_RECEIPT_PROCESSOR:
                    return new DeleteExecutionReceiptEntryProcessor();
                case RUN_ARCHIVE_RECORD:
                    return new RunArchiveRecord();
                case RUN_ARCHIVE_PROCESSOR:
                    return new RunArchiveEntryProcessor();
                case GROUP_STATE_KEY:
                    return new GroupStateKey();
                case GROUP_STATE_RECORD:
                    return new GroupStateRecord();
                case GROUP_STATE_PROCESSOR:
                    return new GroupStateEntryProcessor();
                case PIPELINE_WORK_KEY:
                    return new PipelineWorkKey();
                case PIPELINE_HISTORY_KEY:
                    return new PipelineHistoryKey();
                case PIPELINE_WORK_RECORD:
                    return new PipelineWorkRecord();
                case PIPELINE_WORK_PROCESSOR:
                    return new PipelineWorkEntryProcessor();
                case PIPELINE_HISTORY_RECORD:
                    return new PipelineHistoryRecord();
                case PIPELINE_HISTORY_PROCESSOR:
                    return new PipelineHistoryEntryProcessor();
                case SAVEPOINT_BASELINE_RECORD:
                    return new SavepointBaselineRecord();
                case SAVEPOINT_BASELINE_PROCESSOR:
                    return new SavepointBaselineEntryProcessor();
                default:
                    throw new IllegalArgumentException("Unknown type id " + typeId);
            }
        }
    }
}
