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

package org.apache.seatunnel.connectors.seatunnel.file.config;

import java.io.Serializable;

/** How a file source reacts to a row that fails to be converted into a {@code SeaTunnelRow}. */
public enum ParseErrorHandleWay implements Serializable {
    /** Fail the task on the first row that cannot be converted. This is the default. */
    FAIL,
    /**
     * Skip a row that fails during the conversion of an already-delimited record into a row, and
     * continue with the next one. Other failures (I/O, charset, configuration, ...) still fail the
     * task.
     */
    SKIP
}
