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

import org.apache.seatunnel.api.sink.SinkCommitter;

import java.io.IOException;
import java.util.List;

/**
 * Submits only upload receipts owned by a completed engine checkpoint.
 *
 * <p>Restored receipts are checked against the exact provider ID, file owner and operation.
 */
final class TableauCommitter implements SinkCommitter<TableauUpload> {
    private static final long serialVersionUID = 1L;

    private final TableauConfig options;
    private final String scope;

    TableauCommitter(TableauConfig options, String scope) {
        this.options = options;
        this.scope = scope;
    }

    /**
     * Waits for successful provider processing before acknowledging the engine commit.
     *
     * <p>The receipt's identity protects retries from creating another Salesforce upload.
     */
    @Override
    public List<TableauUpload> commit(List<TableauUpload> receipts) throws IOException {
        for (TableauUpload upload : receipts) {
            complete(upload, false);
        }
        return List.of();
    }

    /**
     * Reconciles the last durable checkpoint before accepting more writer input.
     *
     * <p>Only this previously acknowledged header is eligible for processing on restore.
     */
    void recover(TableauUpload upload) throws IOException {
        complete(upload, true);
    }

    private synchronized void complete(TableauUpload upload, boolean recovered) throws IOException {
        upload.validate(options, scope);
        if (!upload.completed) {
            try (TableauHttp http = new TableauHttp(options)) {
                new TableauApi(options, http).complete(upload, recovered);
                upload.completed = true;
            }
        }
    }

    /**
     * Leaves failed or aborted staging inert for explicit operator reconciliation.
     *
     * <p>No deletion or processing is triggered for an aborted checkpoint.
     */
    @Override
    public void abort(List<TableauUpload> receipts) {}
}
