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

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import lombok.Getter;
import lombok.RequiredArgsConstructor;

import java.io.IOException;

/** A final barrier uses a fixed ID. Its timestamp and execution identify the pending handover. */
@Getter
@RequiredArgsConstructor
public final class FinalBarrierRequest {
    private final TaskAttemptId attempt;
    private final long timestamp;

    /** Encode the attempt and barrier as one request to the parent worker. */
    public void writeTo(ObjectDataOutput out) throws IOException {
        attempt.writeTo(out);
        out.writeLong(timestamp);
    }

    /** Decode the attempt before reading its barrier timestamp. */
    public static FinalBarrierRequest readFrom(ObjectDataInput in) throws IOException {
        return new FinalBarrierRequest(TaskAttemptId.readFrom(in), in.readLong());
    }
}
