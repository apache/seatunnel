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
package org.apache.seatunnel.connectors.seatunnel.tablestore.source;

import org.apache.seatunnel.api.source.SourceSplit;

import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
@AllArgsConstructor(access = AccessLevel.PRIVATE)
public class TableStoreSourceSplit implements SourceSplit {

    private static final long serialVersionUID = 6471832674315580956L;
    private Integer splitId;
    private String tableName;
    private String primaryKey;

    // Unassigned splits and checkpoints written before tunnel tracking have no tunnel ID.
    @Getter(AccessLevel.PACKAGE)
    private final String tunnelId;

    @Getter(AccessLevel.PACKAGE)
    private final String replayTunnelName;

    // The SDK can advance the service cursor beyond a restored SeaTunnel checkpoint.
    @Getter(AccessLevel.PACKAGE)
    private final long streamStartMillis;

    @Getter(AccessLevel.PACKAGE)
    private final boolean baseReadComplete;

    public TableStoreSourceSplit(Integer splitId, String tableName, String primaryKey) {
        this(splitId, tableName, primaryKey, null);
    }

    TableStoreSourceSplit(Integer splitId, String tableName, String primaryKey, String tunnelId) {
        this(splitId, tableName, primaryKey, tunnelId, null, 0L, false);
    }

    TableStoreSourceSplit withTunnel(String tunnelId, String replayTunnelName) {
        return new TableStoreSourceSplit(
                splitId,
                tableName,
                primaryKey,
                tunnelId,
                replayTunnelName,
                streamStartMillis,
                baseReadComplete);
    }

    TableStoreSourceSplit withProgress(long streamStartMillis, boolean baseReadComplete) {
        return new TableStoreSourceSplit(
                splitId,
                tableName,
                primaryKey,
                tunnelId,
                replayTunnelName,
                streamStartMillis,
                baseReadComplete);
    }

    @Override
    public String splitId() {
        return splitId.toString();
    }
}
