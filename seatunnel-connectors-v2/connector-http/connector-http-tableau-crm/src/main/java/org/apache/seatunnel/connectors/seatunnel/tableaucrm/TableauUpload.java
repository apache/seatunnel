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
import java.util.HashSet;
import java.util.List;
import java.util.regex.Pattern;

/**
 * Engine-owned receipt for a fully staged, immutable Salesforce upload.
 *
 * <p>The receipt carries only the target and acknowledged record IDs. A partially uploaded file can
 * never become a commit candidate.
 */
final class TableauUpload implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Pattern FILE = Pattern.compile("SeaTunnel[0-9a-f]{32}_[0-9a-f]{64}");
    final String scope;
    final String id;
    final String alias;
    final String file;
    final List<String> parts;
    final long rows;
    final long startRow;
    final boolean providerAlreadySubmitted;
    // Shared by the task-local writer and committer. Recovered receipts are checked again.
    transient volatile boolean completed;

    TableauUpload(
            String scope,
            String id,
            String alias,
            String file,
            List<String> parts,
            long rows,
            long startRow,
            boolean providerAlreadySubmitted) {
        this.scope = scope;
        this.id = id;
        this.alias = alias;
        this.file = file;
        this.parts = List.copyOf(parts);
        this.rows = rows;
        this.startRow = startRow;
        this.providerAlreadySubmitted = providerAlreadySubmitted;
    }

    String ownerPrefix() {
        return TableauApi.ownerPrefix(scope, startRow);
    }

    /**
     * Refuses an ownership mismatch before any recovered request can reach Salesforce.
     *
     * <p>Paths and Salesforce query values come solely from validated receipt identifiers.
     */
    void validate(TableauConfig config, String expectedScope) {
        boolean target =
                config.timestampAlias
                        ? alias != null && alias.matches(config.dataset + "_[0-9]{13}")
                        : config.dataset.equals(alias);
        if (!expectedScope.equals(scope)
                || !target
                || !TableauConfig.objectId(id)
                || startRow < 0L
                || file == null
                || !FILE.matcher(file).matches()
                || !file.startsWith(ownerPrefix() + "_")
                || parts == null
                || parts.isEmpty() != providerAlreadySubmitted
                || parts.size() > TableauConfig.MAX_PARTS
                || rows <= 0
                || config.expectedRows != null
                        && (config.expectedRows.longValue() != rows || startRow != 0L)
                || parts.stream().anyMatch(part -> !TableauConfig.objectId(part))
                || new HashSet<>(parts).size() != parts.size()) {
            throw TableauConfig.invalid(
                    TableauSinkOptions.DATASET, "upload checkpoint scope changed or is invalid");
        }
    }
}
