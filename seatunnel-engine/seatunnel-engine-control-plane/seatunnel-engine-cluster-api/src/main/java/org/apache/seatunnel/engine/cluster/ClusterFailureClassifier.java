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

package org.apache.seatunnel.engine.cluster;

/**
 * Classifies exceptions emitted by one cluster backend. {@link ClusterFailures} shares installed
 * classifiers across operations and threads. Implementations must tolerate concurrent calls and
 * return false for failures they do not recognize.
 */
public interface ClusterFailureClassifier {

    /**
     * Tests the original failure of a cluster operation. The engine peels all enclosing causes
     * before dispatching here. A provider should recognize only failures defined by its backend.
     *
     * @param rootCause innermost failure, never null
     * @return whether retrying the operation is appropriate under the backend's contract
     */
    boolean isRetryable(Throwable rootCause);

    /**
     * Tests a failure at a member-lifecycle boundary. A direct inactive-member exception lets
     * metrics and cleanup paths finish quietly during shutdown.
     *
     * @param failure failure reported by the backend, with its original wrapping
     * @return whether the local member has stopped
     */
    boolean isMemberInactive(Throwable failure);
}
