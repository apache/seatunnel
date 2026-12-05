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

import org.apache.seatunnel.engine.common.exception.JobExecutionException;
import org.apache.seatunnel.engine.common.exception.SavepointException;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ProtocolException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MemberReplyProtocolTest {
    @Test
    void acceptsVersionOneSuccessIncludingAnEmptyBody() throws Exception {
        assertArrayEquals(
                new byte[] {'Z', 'R', 'P', 'L', 0, 1, 0, 0},
                MemberReplyProtocol.success(new byte[0]));
        assertArrayEquals(
                new byte[] {-1, 2},
                MemberReplyProtocol.decode(MemberReplyProtocol.success(new byte[] {-1, 2})));
    }

    @Test
    void preservesInvalidServiceArgumentsAcrossMemberHops() {
        byte[] response =
                MemberReplyProtocol.failure(new IllegalArgumentException("missing restore point"));
        assertThrows(IllegalArgumentException.class, () -> MemberReplyProtocol.decode(response));
        byte[] failedJob =
                MemberReplyProtocol.failure(new JobExecutionException("duplicate job id"));
        assertThrows(JobExecutionException.class, () -> MemberReplyProtocol.decode(failedJob));
        byte[] failedSavepoint = MemberReplyProtocol.failure(new SavepointException("job stopped"));
        assertThrows(SavepointException.class, () -> MemberReplyProtocol.decode(failedSavepoint));
        byte[] malformed = MemberReplyProtocol.failure(new ProtocolException("trailing data"));
        assertThrows(ProtocolException.class, () -> MemberReplyProtocol.decode(malformed));
    }

    @Test
    void rejectsUnknownVersionsOutcomesAndInvalidDiagnostics() {
        assertThrows(
                ProtocolException.class,
                () -> MemberReplyProtocol.decode(new byte[] {'Z', 'R', 'P', 'L', 0, 2, 0, 0}));
        assertThrows(
                ProtocolException.class,
                () -> MemberReplyProtocol.decode(new byte[] {'Z', 'R', 'P', 'L', 0, 1, 0, 99}));
        assertThrows(
                IOException.class,
                () -> MemberReplyProtocol.decode(new byte[] {'Z', 'R', 'P', 'L', 0, 1, 0, 1, -1}));
    }
}
