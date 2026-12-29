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

package org.apache.seatunnel.resource.process.ipc.protocol;

import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;

/**
 * Encodes the fields of one typed payload without embedding its Java class in the wire format.
 *
 * @param <PayloadT> request payload accepted by the command
 */
@FunctionalInterface
public interface IpcPayloadWriter<PayloadT> {
    /**
     * Writes fields in the order consumed by the command's reader.
     *
     * @param payload value supplied by the sender
     * @param output current frame payload, owned by the encoder
     * @throws IOException if serialization fails
     */
    void write(PayloadT payload, ObjectDataOutput output) throws IOException;
}
