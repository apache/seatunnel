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

package org.apache.seatunnel.engine.core.serializable;

import org.apache.seatunnel.engine.common.serializeable.SeaTunnelFactoryIdConstant;

import com.hazelcast.internal.serialization.impl.FactoryIdHelper;

/** Stable factory and type IDs used by the 3.1 Hazelcast job-data serializer. */
public final class LegacyJobTypeIds {
    private LegacyJobTypeIds() {}

    public static final int LOGICAL_DAG = 0;

    public static final int LOGICAL_VERTEX = 1;

    public static final int LOGICAL_EDGE = 2;

    public static final int JOB_IMMUTABLE_INFORMATION = 3;

    public static final int JOB_INFO = 4;

    public static final int COMMON_PLUGIN_JAR = 5;

    public static final int CONNECTOR_PLUGIN_JAR = 6;

    public static final int CONNECTOR_JAR_REF_COUNT = 7;

    public static final int FACTORY_ID =
            FactoryIdHelper.getFactoryId(
                    SeaTunnelFactoryIdConstant.SEATUNNEL_JOB_DATA_SERIALIZER_FACTORY,
                    SeaTunnelFactoryIdConstant.SEATUNNEL_JOB_DATA_SERIALIZER_FACTORY_ID);

}
