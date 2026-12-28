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

package org.apache.seatunnel.engine.e2e.siblingrestore;

import org.apache.seatunnel.api.configuration.RuntimeJobConfig;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;

/**
 * Writer that parks on its first row until the E2E test permits the injected failure, then throws
 * once so the surrounding pipeline has to consume a restore attempt. Writers created by the
 * restored attempt behave like a normal sink and simply drop their rows.
 */
public class RetryableFailureTestSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void> {

    private final RuntimeJobConfig config;
    private boolean observed;

    public RetryableFailureTestSinkWriter(RuntimeJobConfig config) {
        this.config = config;
    }

    @Override
    public void write(SeaTunnelRow element) {
        if (observed) {
            return;
        }
        observed = true;
        RuntimeJobConfig route = config.get("env").get("custom_parameters").get("route");
        if (!route.isMissing()) {
            String name = (String) route.scalar();
            RetryableFailureGate.recordRoute(name + ":" + element.getField(0));
            if ("west".equals(name) && RetryableFailureGate.claimRestoredWriter()) {
                throw new RuntimeException("Injected failure before the first periodic checkpoint");
            }
            return;
        }
        String output = (String) config.get("source").get(1).get("plugin_output").scalar();
        if (!RetryableFailureGate.claimFirstWriter()) {
            RetryableFailureGate.restoredOutput = output;
            return;
        }
        RetryableFailureGate.initialOutput = output;
        try {
            RetryableFailureGate.awaitFailurePermit();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(
                    "Interrupted while waiting for the injected sibling-pipeline failure", e);
        }
        RetryableFailureGate.markFailureThrown();
        throw new RuntimeException("Injected first-row failure of the retryable sibling pipeline");
    }

    @Override
    public void close() {}
}
