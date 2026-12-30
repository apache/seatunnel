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

package org.apache.seatunnel.connectors.seatunnel.rocketmq.sink;

import org.apache.rocketmq.common.message.Message;

public interface RocketMqProducerSender extends AutoCloseable {

    /** Send data to RocketMq. */
    void send(Message message);

    /**
     * Waits until RocketMq has answered all messages sent so far. Fails if one of them was not
     * accepted. Called at every checkpoint.
     */
    default void flush() {}

    /** Stops the producer without waiting for open sends. */
    void abort();
}
