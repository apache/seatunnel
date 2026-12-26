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

package org.apache.seatunnel.connectors.seatunnel.tableaucrm;

import java.io.Serializable;

/**
 * Stores the latest eligible upload and total input count for restart.
 *
 * <p>Unstaged payloads, authentication and temporary file paths stay out of checkpoints.
 */
final class TableauState implements Serializable {
    private static final long serialVersionUID = 1L;

    final String scope;
    final long accepted;
    final TableauUpload pending;

    TableauState(String scope, long accepted, TableauUpload pending) {
        this.scope = scope;
        this.accepted = accepted;
        this.pending = pending;
    }
}
