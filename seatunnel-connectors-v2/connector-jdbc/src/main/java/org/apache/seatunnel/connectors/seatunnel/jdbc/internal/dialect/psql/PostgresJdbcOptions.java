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

package org.apache.seatunnel.connectors.seatunnel.jdbc.internal.dialect.psql;

import org.apache.seatunnel.api.configuration.Option;
import org.apache.seatunnel.api.configuration.Options;

/**
 * PostgreSQL JDBC choices that must not change generic catalog or CDC type interpretation.
 *
 * <p>Native vectors require an explicit choice because existing jobs can consume pgvector as text.
 */
public final class PostgresJdbcOptions {

    /**
     * Controls JDBC discovery and generated DDL without changing the shared PostgreSQL converter.
     * Omitted configuration retains legacy STRING fallback and unsupported-type errors.
     */
    public static final Option<VectorMapping> VECTOR_MAPPING =
            Options.key("postgres.vector_mapping")
                    .enumType(VectorMapping.class)
                    .defaultValue(VectorMapping.LEGACY)
                    .withDescription(
                            "PostgreSQL JDBC vector mapping: legacy preserves existing type mapping; "
                                    + "native maps pgvector to FLOAT_VECTOR and enables vector DDL. "
                                    + "Only supported by the PostgreSQL JDBC dialect, not CDC or compatible vendors.");

    private PostgresJdbcOptions() {}

    /**
     * Selects the row representation for PostgreSQL JDBC discovery.
     *
     * <p>LEGACY is the compatibility default; NATIVE is an explicit schema change for vector
     * columns.
     */
    public enum VectorMapping {
        LEGACY,
        NATIVE
    }
}
