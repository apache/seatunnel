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

package org.apache.seatunnel.connectors.seatunnel.kafka.state;

import lombok.AllArgsConstructor;
import lombok.Data;

import java.io.Serializable;
import java.util.Properties;

@Data
@AllArgsConstructor
public class KafkaSinkState implements Serializable {

    private static final long serialVersionUID = 2869157152556145465L;
    private final String transactionId;
    private final String transactionIdPrefix;
    private final long checkpointId;
    private final Properties kafkaProperties;
    // Absent in older checkpoints; null preserves the pre-merge state format's behavior.
    private final byte[] pendingCanalUpdate;

    public KafkaSinkState(
            String transactionId,
            String transactionIdPrefix,
            long checkpointId,
            Properties kafkaProperties) {
        this(transactionId, transactionIdPrefix, checkpointId, kafkaProperties, null);
    }
}
