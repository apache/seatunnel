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
package org.apache.seatunnel.connectors.seatunnel.curve;

import org.apache.seatunnel.api.source.SourceSplit;

/**
 * Checkpoints the publication of one Curve chain aggregate.
 *
 * <p>Before publication, a recovered reader fetches the current aggregate. Once the row has been
 * collected, recovery can finish using the terminal marker alone.
 */
final class CurveSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;

    private final String scope;
    private boolean finished;

    CurveSplit(String scope) {
        this.scope = scope;
    }

    @Override
    public String splitId() {
        return "curve-finance-plume-mainnet";
    }

    boolean finished() {
        return finished;
    }

    /**
     * Advances the split under the same collector lock used to publish its only row.
     *
     * <p>After this point, the finished split is sufficient for a complete recovery.
     */
    void complete() {
        finished = true;
    }

    /**
     * Detaches the terminal marker for engine serialization.
     *
     * <p>The marker contains neither response bytes nor the API key.
     */
    CurveSplit copy() {
        CurveSplit copy = new CurveSplit(scope);
        copy.finished = finished;
        return copy;
    }

    void validate(CurveConfig config) {
        if (!config.scope.equals(scope)) {
            throw new CurveException("checkpoint endpoint or credential scope changed");
        }
    }
}
