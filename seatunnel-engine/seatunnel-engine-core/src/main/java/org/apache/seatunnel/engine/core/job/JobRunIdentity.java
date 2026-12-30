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

package org.apache.seatunnel.engine.core.job;

import lombok.Value;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.UUID;

/**
 * Durable owner of one submission, shared by its registration and delayed cleanup. Older clusters
 * persisted only an initialization time. That representation is preserved byte-for-byte for
 * conditional map updates and never matches a newly submitted run.
 */
@Value
public class JobRunIdentity {
    private static final long WITH_RUN_ID = -1L;

    long initializationTimestamp;
    UUID runId;

    /** The first long in an older record is the non-negative epoch time. */
    public static JobRunIdentity read(DataInput input) throws IOException {
        long first = input.readLong();
        if (first >= 0) {
            return new JobRunIdentity(first, null);
        }
        if (first != WITH_RUN_ID) {
            throw new IOException("Unrecognized job run format: " + first);
        }
        long timestamp = input.readLong();
        if (timestamp < 0) {
            throw new IOException("Invalid job initialization timestamp: " + timestamp);
        }
        return new JobRunIdentity(timestamp, new UUID(input.readLong(), input.readLong()));
    }

    public void write(DataOutput output) throws IOException {
        if (initializationTimestamp < 0) {
            throw new IOException(
                    "Invalid job initialization timestamp: " + initializationTimestamp);
        }
        if (runId != null) {
            output.writeLong(WITH_RUN_ID);
        }
        output.writeLong(initializationTimestamp);
        if (runId != null) {
            output.writeLong(runId.getMostSignificantBits());
            output.writeLong(runId.getLeastSignificantBits());
        }
    }
}
