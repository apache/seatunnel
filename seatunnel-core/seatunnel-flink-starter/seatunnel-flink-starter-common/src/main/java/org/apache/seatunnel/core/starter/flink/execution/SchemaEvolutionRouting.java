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

package org.apache.seatunnel.core.starter.flink.execution;

import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SupportSchemaEvolutionSink;

/** Decides whether a stream needs Flink's internal schema-evolution sink routing. */
final class SchemaEvolutionRouting {

    private SchemaEvolutionRouting() {}

    static boolean isRequired(boolean isStreaming, DataStreamTableInfo stream, SeaTunnelSink sink) {
        return isStreaming
                && stream.isSchemaEvolutionEnabled()
                && sink instanceof SupportSchemaEvolutionSink;
    }

    /**
     * SeaTunnel 3.1.0 put a schema handler before every streaming sink that supports schema
     * evolution, also when schema evolution was off. Such a stream keeps an operator in that place,
     * so that a 3.1.0 savepoint can still be restored.
     */
    static boolean keepsLegacySchemaHandler(
            boolean isStreaming, DataStreamTableInfo stream, SeaTunnelSink sink) {
        return isStreaming
                && !stream.isSchemaEvolutionEnabled()
                && sink instanceof SupportSchemaEvolutionSink;
    }
}
