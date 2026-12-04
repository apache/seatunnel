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

package org.apache.seatunnel.engine.cluster.hazelcast;

import org.apache.seatunnel.engine.cluster.ClusterFailureClassifier;
import org.apache.seatunnel.engine.common.exception.JobDefineCheckException;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.JobRestoreInProgressException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;

import com.hazelcast.client.impl.protocol.ClientExceptionFactory;
import com.hazelcast.client.impl.protocol.ClientProtocolErrorCodes;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.core.OperationTimeoutException;
import com.hazelcast.instance.impl.OutOfMemoryErrorDispatcher;
import com.hazelcast.spi.exception.RetryableHazelcastException;

/** Maps Hazelcast member and client failures to SeaTunnel 3.1.0 behavior. */
public final class HazelcastEngineFailures implements ClusterFailureClassifier {

    /**
     * Registers the four legacy client protocol error IDs, preserving their order and their exact
     * exception classes on both ends of the connection.
     *
     * @param factory client protocol factory for one connection owner
     */
    public static void registerClientExceptions(ClientExceptionFactory factory) {
        int first = ClientProtocolErrorCodes.USER_EXCEPTIONS_RANGE_START;
        factory.register(first, SeaTunnelEngineException.class, SeaTunnelEngineException::new);
        factory.register(first + 1, JobNotFoundException.class, JobNotFoundException::new);
        factory.register(first + 2, JobDefineCheckException.class, JobDefineCheckException::new);
        factory.register(
                first + 3, JobRestoreInProgressException.class, JobRestoreInProgressException::new);
    }

    /**
     * Notifies registered Hazelcast member and client OOM handlers before the error is rethrown.
     */
    public static void onOutOfMemory(OutOfMemoryError error) {
        OutOfMemoryErrorDispatcher.onOutOfMemory(error);
    }

    @Override
    public boolean isRetryable(Throwable rootCause) {
        return isMemberInactive(rootCause)
                || rootCause instanceof OperationTimeoutException
                || rootCause instanceof RetryableHazelcastException;
    }

    @Override
    public boolean isMemberInactive(Throwable failure) {
        return failure instanceof HazelcastInstanceNotActiveException;
    }
}
