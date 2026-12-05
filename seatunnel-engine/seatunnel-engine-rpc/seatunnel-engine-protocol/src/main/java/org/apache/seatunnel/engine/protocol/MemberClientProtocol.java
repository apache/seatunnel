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

package org.apache.seatunnel.engine.protocol;

import java.net.ProtocolException;

/** Engine command identifiers used when an authenticated SDK request enters through a worker. */
public final class MemberClientProtocol {
    public static final int MAGIC = 0x5a434c54;

    private MemberClientProtocol() {}

    /** Stable operations in the client forwarding protocol, independent of the external SDK. */
    public enum Command {
        CANCEL(1),
        CHECKPOINT_HISTORY(2),
        CHECKPOINT_OVERVIEW(3),
        HEALTH(4),
        JOB_CHECKPOINT(5),
        JOB_DETAIL(6),
        JOB_INFO(7),
        JOB_METRICS(8),
        JOB_STATUS(9),
        RUNNING_METRICS(10),
        LIST_STATUS(11),
        PRINT(12),
        SAVEPOINT(13),
        SUBMIT(14),
        UPLOAD(15),
        WAIT(16);

        public final int id;

        Command(int id) {
            this.id = id;
        }

        /** Rejects commands introduced by an unknown version before any invocation takes place. */
        public static Command fromId(int id) throws ProtocolException {
            for (Command op : values()) {
                if (op.id == id) {
                    return op;
                }
            }
            throw new ProtocolException("Unknown forwarded job command " + id);
        }
    }
}
