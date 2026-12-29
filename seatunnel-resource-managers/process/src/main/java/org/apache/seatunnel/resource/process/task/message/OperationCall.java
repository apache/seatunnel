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

package org.apache.seatunnel.resource.process.task.message;

import org.apache.seatunnel.engine.server.task.operation.TracingOperation;

import com.hazelcast.cluster.Address;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.io.IOException;

/** A task operation with the destination member or original caller required by its route. */
@Getter
@RequiredArgsConstructor
public final class OperationCall {
    private final TracingOperation operation;
    private final Address address;

    /** Writes the version 1 fields directly, preserving the existing serializer for each value. */
    public void writeTo(ObjectDataOutput out) throws IOException {
        out.writeObject(operation);
        out.writeObject(address);
    }

    /** Reads the corresponding payload after the frame type has been matched. */
    public static OperationCall readFrom(ObjectDataInput in) throws IOException {
        return new OperationCall(in.readObject(), in.readObject());
    }
}
