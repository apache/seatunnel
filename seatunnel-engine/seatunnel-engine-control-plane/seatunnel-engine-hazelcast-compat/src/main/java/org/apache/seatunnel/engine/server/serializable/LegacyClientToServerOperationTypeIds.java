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

import com.hazelcast.internal.serialization.impl.FactoryIdHelper;

/** IDs used to exchange ClientToServerOperation values with 3.1 members. */
public final class LegacyClientToServerOperationTypeIds {
    private LegacyClientToServerOperationTypeIds() {}

    public static final int PRINT_MESSAGE_OPERATOR = 0;

    public static final int SUBMIT_OPERATOR = 1;

    public static final int WAIT_FORM_JOB_COMPLETE_OPERATOR = 2;

    public static final int CANCEL_JOB_OPERATOR = 3;

    public static final int GET_JOB_STATUS_OPERATOR = 4;

    public static final int GET_JOB_METRICS_OPERATOR = 5;

    public static final int GET_JOB_STATE_OPERATION = 6;

    public static final int GET_JOB_INFO_OPERATION = 7;

    public static final int SAVEPOINT_JOB_OPERATOR = 8;

    public static final int GET_CLUSTER_HEALTH_METRICS = 9;

    public static final int GET_RUNNING_JOB_METRICS_OPERATOR = 10;

    public static final int UPLOAD_CONNECTOR_JAR_OPERATION = 11;

    public static final int GET_JOB_CHECKPOINT_OPERATION = 12;

    public static final int GET_CHECKPOINT_OVERVIEW_OPERATION = 13;

    public static final int GET_CHECKPOINT_HISTORY_OPERATION = 14;

    public static final int GET_NODE_HTTP_PORT_OPERATION = 15;

    public static final int GET_JOB_TASK_MAPPING_OPERATION = 16;

    public static final int GET_JOB_DIAGNOSTICS_OPERATION = 17;

    public static final int FACTORY_ID =
            FactoryIdHelper.getFactoryId(
                    SeaTunnelFactoryIdConstant.SEATUNNEL_OPERATION_DATA_SERIALIZER_FACTORY,
                    SeaTunnelFactoryIdConstant.SEATUNNEL_OPERATION_DATA_SERIALIZER_FACTORY_ID);
}
