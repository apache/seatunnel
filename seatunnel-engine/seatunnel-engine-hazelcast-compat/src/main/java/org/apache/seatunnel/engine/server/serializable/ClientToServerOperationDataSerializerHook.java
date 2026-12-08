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

import org.apache.seatunnel.engine.hazelcast.compat.HazelcastMemberRpcOperation;
import org.apache.seatunnel.engine.server.operation.CancelJobOperation;
import org.apache.seatunnel.engine.server.operation.GetCheckpointHistoryOperation;
import org.apache.seatunnel.engine.server.operation.GetCheckpointOverviewOperation;
import org.apache.seatunnel.engine.server.operation.GetClusterHealthMetricsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobCheckpointOperation;
import org.apache.seatunnel.engine.server.operation.GetJobDetailStatusOperation;
import org.apache.seatunnel.engine.server.operation.GetJobDiagnosticsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobInfoOperation;
import org.apache.seatunnel.engine.server.operation.GetJobMetricsOperation;
import org.apache.seatunnel.engine.server.operation.GetJobStatusOperation;
import org.apache.seatunnel.engine.server.operation.GetJobTaskMappingOperation;
import org.apache.seatunnel.engine.server.operation.GetNodeHttpPortOperation;
import org.apache.seatunnel.engine.server.operation.GetRunningJobMetricsOperation;
import org.apache.seatunnel.engine.server.operation.PrintMessageOperation;
import org.apache.seatunnel.engine.server.operation.SavePointJobOperation;
import org.apache.seatunnel.engine.server.operation.SubmitJobOperation;
import org.apache.seatunnel.engine.server.operation.UploadConnectorJarOperation;
import org.apache.seatunnel.engine.server.operation.WaitForJobCompleteOperation;

import com.hazelcast.internal.serialization.DataSerializerHook;
import com.hazelcast.nio.serialization.DataSerializableFactory;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;
import com.hazelcast.spi.annotation.PrivateApi;

/**
 * A Java Service Provider hook for Hazelcast's Identified Data Serializable mechanism. This is
 * private API. All about the Operation's data serializable define in this class.
 */
@PrivateApi
public final class ClientToServerOperationDataSerializerHook implements DataSerializerHook {
    public static final int PRINT_MESSAGE_OPERATOR =
            LegacyClientToServerOperationTypeIds.PRINT_MESSAGE_OPERATOR;
    public static final int SUBMIT_OPERATOR = LegacyClientToServerOperationTypeIds.SUBMIT_OPERATOR;

    public static final int WAIT_FORM_JOB_COMPLETE_OPERATOR =
            LegacyClientToServerOperationTypeIds.WAIT_FORM_JOB_COMPLETE_OPERATOR;

    public static final int CANCEL_JOB_OPERATOR =
            LegacyClientToServerOperationTypeIds.CANCEL_JOB_OPERATOR;

    public static final int GET_JOB_STATUS_OPERATOR =
            LegacyClientToServerOperationTypeIds.GET_JOB_STATUS_OPERATOR;

    public static final int GET_JOB_METRICS_OPERATOR =
            LegacyClientToServerOperationTypeIds.GET_JOB_METRICS_OPERATOR;

    public static final int GET_JOB_STATE_OPERATION =
            LegacyClientToServerOperationTypeIds.GET_JOB_STATE_OPERATION;

    public static final int GET_JOB_INFO_OPERATION =
            LegacyClientToServerOperationTypeIds.GET_JOB_INFO_OPERATION;

    public static final int SAVEPOINT_JOB_OPERATOR =
            LegacyClientToServerOperationTypeIds.SAVEPOINT_JOB_OPERATOR;

    public static final int GET_CLUSTER_HEALTH_METRICS =
            LegacyClientToServerOperationTypeIds.GET_CLUSTER_HEALTH_METRICS;

    public static final int GET_RUNNING_JOB_METRICS_OPERATOR =
            LegacyClientToServerOperationTypeIds.GET_RUNNING_JOB_METRICS_OPERATOR;

    public static final int UPLOAD_CONNECTOR_JAR_OPERATION =
            LegacyClientToServerOperationTypeIds.UPLOAD_CONNECTOR_JAR_OPERATION;

    public static final int GET_JOB_CHECKPOINT_OPERATION =
            LegacyClientToServerOperationTypeIds.GET_JOB_CHECKPOINT_OPERATION;
    public static final int GET_CHECKPOINT_OVERVIEW_OPERATION =
            LegacyClientToServerOperationTypeIds.GET_CHECKPOINT_OVERVIEW_OPERATION;
    public static final int GET_CHECKPOINT_HISTORY_OPERATION =
            LegacyClientToServerOperationTypeIds.GET_CHECKPOINT_HISTORY_OPERATION;
    public static final int GET_NODE_HTTP_PORT_OPERATION =
            LegacyClientToServerOperationTypeIds.GET_NODE_HTTP_PORT_OPERATION;
    public static final int GET_JOB_TASK_MAPPING_OPERATION =
            LegacyClientToServerOperationTypeIds.GET_JOB_TASK_MAPPING_OPERATION;
    public static final int GET_JOB_DIAGNOSTICS_OPERATION =
            LegacyClientToServerOperationTypeIds.GET_JOB_DIAGNOSTICS_OPERATION;

    public static final int FACTORY_ID = LegacyClientToServerOperationTypeIds.FACTORY_ID;

    @Override
    public int getFactoryId() {
        return FACTORY_ID;
    }

    /**
     * Registers all client-triggered operations.
     *
     * <p>Keep existing type ids stable for backward compatibility and only append new ones.
     */
    @Override
    public DataSerializableFactory createFactory() {
        return new Factory();
    }

    private static class Factory implements DataSerializableFactory {
        @Override
        public IdentifiedDataSerializable create(int typeId) {
            switch (typeId) {
                case HazelcastMemberRpcOperation.TYPE:
                    return new HazelcastMemberRpcOperation();
                case PRINT_MESSAGE_OPERATOR:
                    return new PrintMessageOperation();
                case SUBMIT_OPERATOR:
                    return new SubmitJobOperation();
                case WAIT_FORM_JOB_COMPLETE_OPERATOR:
                    return new WaitForJobCompleteOperation();
                case CANCEL_JOB_OPERATOR:
                    return new CancelJobOperation();
                case GET_JOB_STATUS_OPERATOR:
                    return new GetJobStatusOperation();
                case GET_JOB_METRICS_OPERATOR:
                    return new GetJobMetricsOperation();
                case GET_JOB_STATE_OPERATION:
                    return new GetJobDetailStatusOperation();
                case GET_JOB_INFO_OPERATION:
                    return new GetJobInfoOperation();
                case SAVEPOINT_JOB_OPERATOR:
                    return new SavePointJobOperation();
                case GET_CLUSTER_HEALTH_METRICS:
                    return new GetClusterHealthMetricsOperation();
                case GET_RUNNING_JOB_METRICS_OPERATOR:
                    return new GetRunningJobMetricsOperation();
                case UPLOAD_CONNECTOR_JAR_OPERATION:
                    return new UploadConnectorJarOperation();
                case GET_JOB_CHECKPOINT_OPERATION:
                    return new GetJobCheckpointOperation();
                case GET_CHECKPOINT_OVERVIEW_OPERATION:
                    return new GetCheckpointOverviewOperation();
                case GET_CHECKPOINT_HISTORY_OPERATION:
                    return new GetCheckpointHistoryOperation();
                case GET_NODE_HTTP_PORT_OPERATION:
                    return new GetNodeHttpPortOperation();
                case GET_JOB_TASK_MAPPING_OPERATION:
                    return new GetJobTaskMappingOperation();
                case GET_JOB_DIAGNOSTICS_OPERATION:
                    return new GetJobDiagnosticsOperation();
                default:
                    throw new IllegalArgumentException("Unknown type id " + typeId);
            }
        }
    }
}
