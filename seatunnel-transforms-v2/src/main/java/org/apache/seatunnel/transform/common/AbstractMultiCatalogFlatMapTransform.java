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

package org.apache.seatunnel.transform.common;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelFlatMapTransform;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;

import java.util.ArrayList;
import java.util.List;

/** Abstract class for multi-table flat map transform. */
public abstract class AbstractMultiCatalogFlatMapTransform extends AbstractMultiCatalogTransform
        implements SeaTunnelFlatMapTransform<SeaTunnelRow> {

    // Preserve the descriptor used by 3.1.0 plans when adding the flush method.
    private static final long serialVersionUID = -7262605268768191912L;

    public AbstractMultiCatalogFlatMapTransform(
            List<CatalogTable> inputCatalogTables, ReadonlyConfig config) {
        super(inputCatalogTables, config);
    }

    @Override
    protected SeaTunnelTransform<SeaTunnelRow> composeTransforms(
            List<SeaTunnelTransform<SeaTunnelRow>> transforms) {
        if (transforms.size() == 1) {
            return transforms.get(0);
        }
        return new ChainedFlatMapTransform(transforms);
    }

    @Override
    public List<SeaTunnelRow> flatMap(SeaTunnelRow row) {
        if (transformMap.size() == 1) {
            return ((SeaTunnelFlatMapTransform<SeaTunnelRow>)
                            transformMap.values().iterator().next())
                    .flatMap(row);
        }
        return ((SeaTunnelFlatMapTransform<SeaTunnelRow>) transformMap.get(row.getTableId()))
                .flatMap(row);
    }

    /** Flushes every per-table transform; the rows of each table stay in their input order. */
    @Override
    public List<SeaTunnelRow> flush() {
        List<SeaTunnelRow> rows = new ArrayList<>();
        for (SeaTunnelTransform<SeaTunnelRow> transform : transformMap.values()) {
            rows.addAll(((SeaTunnelFlatMapTransform<SeaTunnelRow>) transform).flush());
        }
        return rows;
    }
}
