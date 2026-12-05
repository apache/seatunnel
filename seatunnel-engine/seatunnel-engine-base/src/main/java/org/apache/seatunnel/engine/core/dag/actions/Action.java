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

package org.apache.seatunnel.engine.core.dag.actions;

import org.apache.seatunnel.engine.core.job.ConnectorJarIdentifier;

import lombok.NonNull;

import java.io.Serializable;
import java.net.URL;
import java.util.List;
import java.util.Set;

/**
 * A source, transform or sink in the logical job graph. The planner links its inputs before
 * creating tasks. Checkpoint state is matched by action name when a job is restored.
 */
public interface Action extends Serializable {
    /** Returns the name used in the plan and to identify this action in checkpoint state. */
    @NonNull String getName();

    /**
     * Sets the name used in the plan and when matching this action to restored checkpoint state.
     */
    void setName(@NonNull String name);

    /** Returns the direct inputs of this action in the order they were attached. */
    @NonNull List<Action> getUpstream();

    /** Adds an input edge from the supplied action to this action. */
    void addUpstream(@NonNull Action action);

    /** Returns the configured number of parallel instances for this action. */
    int getParallelism();

    /** Sets the parallelism used when the logical graph is translated into tasks. */
    void setParallelism(int parallelism);

    /** Returns the logical action ID used to identify this operator within the job. */
    long getId();

    /** Returns the JAR locations required to load this action and its connector classes. */
    Set<URL> getJarUrls();

    /**
     * Returns the connector archive identifiers to resolve when deploying this action to a member.
     */
    Set<ConnectorJarIdentifier> getConnectorJarIdentifiers();

    /** Returns the action configuration carried with the logical graph. */
    Config getConfig();
}
