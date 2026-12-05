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

package org.apache.seatunnel.api.table.factory;

import org.apache.seatunnel.api.table.connector.TableSink;

import java.util.Collections;
import java.util.List;

/** Creates a table sink during job planning. */
public interface TableSinkFactory<IN, StateT, CommitInfoT, AggregatedCommitInfoT> extends Factory {

    /**
     * Creates the table sink for a configured plugin instance. The planner supplies the input
     * catalog table, resolved options and connector class loader through the context. A factory
     * that only describes a legacy sink may inherit the default implementation.
     *
     * @param context the non-null planning context for this sink
     * @return the table sink used to construct the connector
     * @throws UnsupportedOperationException from the default implementation to select the legacy
     *     sink
     */
    default TableSink<IN, StateT, CommitInfoT, AggregatedCommitInfoT> createSink(
            TableSinkFactoryContext context) {
        throw new UnsupportedOperationException(FactoryUtil.LEGACY_FACTORY_MESSAGE);
    }

    /**
     * Returns the option keys whose values must retain their table placeholders when building the
     * sink context.
     *
     * @deprecated Retained for connectors that perform their own placeholder substitution.
     */
    @Deprecated
    default List<String> excludeTablePlaceholderReplaceKeys() {
        return Collections.emptyList();
    }
}
