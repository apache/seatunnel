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
package org.apache.seatunnel.connectors.seatunnel.commcare;

import java.io.Serializable;

/**
 * A provider-discovered form namespace and its optional display label.
 *
 * <p>Namespaces are the identity, even when localized display labels are equal.
 */
final class CommCareForm implements Serializable {
    private static final long serialVersionUID = 1L;

    final String namespace;
    final String label;

    CommCareForm(String namespace, String label) {
        this.namespace = namespace;
        this.label = label;
    }

    static boolean validNamespace(String value) {
        return value != null
                && !value.isBlank()
                && value.length() <= 2048
                && value.codePoints()
                        .noneMatch(
                                point ->
                                        Character.isISOControl(point)
                                                || Character.isWhitespace(point)
                                                || point >= Character.MIN_SURROGATE
                                                        && point <= Character.MAX_SURROGATE);
    }
}
