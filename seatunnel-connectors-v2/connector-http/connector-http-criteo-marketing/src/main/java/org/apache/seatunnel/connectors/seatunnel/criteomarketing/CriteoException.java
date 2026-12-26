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
package org.apache.seatunnel.connectors.seatunnel.criteomarketing;

/**
 * Carries bounded diagnostic information for a Criteo Marketing read failure.
 *
 * <p>Provider messages and credential values never enter the exception.
 */
final class CriteoException extends RuntimeException {
    private static final long serialVersionUID = 1L;
    final int status;

    CriteoException(String reason) {
        this(reason, 0);
    }

    CriteoException(int status) {
        this("HTTP " + status, status);
    }

    private CriteoException(String reason, int status) {
        super("CriteoMarketing source: " + reason);
        this.status = status;
    }
}
