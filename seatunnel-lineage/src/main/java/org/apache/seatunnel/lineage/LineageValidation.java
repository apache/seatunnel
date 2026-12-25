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

package org.apache.seatunnel.lineage;

/**
 * Argument checks shared by the lineage contract classes.
 *
 * <p>The module POM declares no compile dependencies of its own. The root POM still contributes its
 * shared libraries, including slf4j and log4j, to this module's effective POM, so the contract is
 * not dependency-free. Those inherited libraries do not include {@code StringUtils} or the usual
 * precondition helpers, which is why the checks live here. The contract also avoids SeaTunnel API
 * and connector classes so the same classes can be shaded into the Flink {@code lib} directory.
 */
final class LineageValidation {

    private LineageValidation() {}

    /** Returns the value, rejecting null and whitespace-only text for a required field. */
    static String requireText(String value, String field) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        return value;
    }
}
