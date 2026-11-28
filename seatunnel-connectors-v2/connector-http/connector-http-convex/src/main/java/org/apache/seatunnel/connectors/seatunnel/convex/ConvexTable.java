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
package org.apache.seatunnel.connectors.seatunnel.convex;

import java.io.Serializable;
import java.util.Objects;

/**
 * Identifies a provider table in a named component.
 *
 * <p>The empty component name identifies the root and remains distinct from nested components.
 */
final class ConvexTable implements Comparable<ConvexTable>, Serializable {
    private static final long serialVersionUID = 1L;

    final String component;
    final String table;

    ConvexTable(String component, String table) {
        this.component = component;
        this.table = table;
    }

    @Override
    public int compareTo(ConvexTable other) {
        int order = component.compareTo(other.component);
        return order == 0 ? table.compareTo(other.table) : order;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof ConvexTable)) {
            return false;
        }
        ConvexTable target = (ConvexTable) other;
        return component.equals(target.component) && table.equals(target.table);
    }

    @Override
    public int hashCode() {
        return Objects.hash(component, table);
    }
}
