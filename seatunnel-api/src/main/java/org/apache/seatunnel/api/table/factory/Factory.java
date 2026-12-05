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

import org.apache.seatunnel.api.configuration.util.OptionRule;

/**
 * Identifies a table plugin and describes the options used to configure it. Factories are
 * discovered through {@link java.util.ServiceLoader} in the connector class loader. Implement the
 * source, sink, transform or catalog subinterface for each role the plugin provides.
 */
public interface Factory {

    /**
     * Identifies this plugin within its factory role. Discovery compares identifiers ignoring case.
     * Source and sink factories for the same connector may share an identifier.
     *
     * <p>Use a short name such as {@code kafka}. Append a version when several versions are
     * registered separately, for example {@code elasticsearch-7}.
     */
    String factoryIdentifier();

    /**
     * Describes the options used by the planner for validation and by the web UI for configuration.
     */
    OptionRule optionRule();
}
