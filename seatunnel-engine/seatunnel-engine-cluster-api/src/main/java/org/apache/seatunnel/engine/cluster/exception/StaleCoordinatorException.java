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

package org.apache.seatunnel.engine.cluster.exception;

import org.apache.seatunnel.api.annotation.Experimental;

/**
 * A request came from a coordinator of an older generation.
 *
 * <p>Receivers reject such requests instead of applying them: on the quorum control plane the
 * current generation is the Raft term, so a coordinator that lost leadership cannot mutate state or
 * complete a checkpoint after a new coordinator took over.
 */
@Experimental
public class StaleCoordinatorException extends ClusterException {

    private static final long serialVersionUID = 1L;

    private final long requestEpoch;
    private final long currentEpoch;

    /**
     * Creates a fencing failure.
     *
     * @param requestEpoch generation carried by the rejected request
     * @param currentEpoch generation the receiver has observed
     */
    public StaleCoordinatorException(long requestEpoch, long currentEpoch) {
        super(
                "Rejected a request from coordinator generation "
                        + requestEpoch
                        + "; the current generation is "
                        + currentEpoch);
        this.requestEpoch = requestEpoch;
        this.currentEpoch = currentEpoch;
    }

    /** @return generation carried by the rejected request */
    public long getRequestEpoch() {
        return requestEpoch;
    }

    /** @return generation the receiver has observed */
    public long getCurrentEpoch() {
        return currentEpoch;
    }
}
