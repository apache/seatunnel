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

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.transform.SeaTunnelTransform;
import org.apache.seatunnel.transform.exception.ErrorDataTransformException;

import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.List;

@Slf4j
public abstract class AbstractSeaTunnelTransform<T, R> implements SeaTunnelTransform<T> {

    /**
     * Identifier this class had while its UID was implicit. Pinned so job plans serialized by older
     * versions keep deserializing now that the class has an additional method, and so later changes
     * cannot silently break them. The legacy fixtures under {@code src/test/resources} archive
     * streams carrying this value.
     */
    private static final long serialVersionUID = 8110967804669404390L;

    protected final ErrorHandleWay rowErrorHandleWay;
    protected CatalogTable inputCatalogTable;

    protected volatile CatalogTable outputCatalogTable;

    public AbstractSeaTunnelTransform(@NonNull CatalogTable inputCatalogTable) {
        this(inputCatalogTable, TransformCommonOptions.ROW_ERROR_HANDLE_WAY_OPTION.defaultValue());
    }

    public AbstractSeaTunnelTransform(
            @NonNull CatalogTable inputCatalogTable, ErrorHandleWay rowErrorHandleWay) {
        this.inputCatalogTable = inputCatalogTable;
        this.rowErrorHandleWay = rowErrorHandleWay;
    }

    public CatalogTable getProducedCatalogTable() {
        if (outputCatalogTable == null) {
            synchronized (this) {
                if (outputCatalogTable == null) {
                    outputCatalogTable = transformCatalogTable();
                }
            }
        }

        return outputCatalogTable;
    }

    /**
     * Replaces this transform's input catalog table and invalidates derived state. Subclasses with
     * extra cached state (e.g., row container generators, SQL engines) should override to clear
     * those too. The default implementation is sufficient for transforms whose state is fully
     * captured by {@link #inputCatalogTable} and {@link #outputCatalogTable}.
     */
    public void setInputCatalogTable(@NonNull CatalogTable inputCatalogTable) {
        this.inputCatalogTable = inputCatalogTable;
        this.outputCatalogTable = null;
    }

    /**
     * Hands over the schema of the upstream transform after a schema change. A plain single-table
     * transform has exactly one input, so the first table becomes its input catalog table.
     *
     * <p>The engine calls this plural form on every transform after the first one in the chain
     * ({@code TransformFlowLifeCycle}). Without this bridge the interface's default no-op runs and
     * a subclass override of {@link #setInputCatalogTable(CatalogTable)} is never reached.
     *
     * @param inputCatalogTables produced tables of the previous transform, never null when called
     *     by the engine
     */
    @Override
    public void setInputCatalogTables(List<CatalogTable> inputCatalogTables) {
        if (inputCatalogTables == null || inputCatalogTables.isEmpty()) {
            return;
        }
        setInputCatalogTable(inputCatalogTables.get(0));
    }

    @Override
    public List<CatalogTable> getProducedCatalogTables() {
        return Collections.singletonList(getProducedCatalogTable());
    }

    private CatalogTable transformCatalogTable() {
        TableIdentifier tableIdentifier = transformTableIdentifier();
        TableSchema tableSchema = transformTableSchema();
        return CatalogTable.of(
                tableIdentifier,
                tableSchema,
                inputCatalogTable.getOptions(),
                inputCatalogTable.getPartitionKeys(),
                inputCatalogTable.getComment(),
                inputCatalogTable.getTableId().getCatalogName(),
                inputCatalogTable.getMetadataSchema());
    }

    public R transform(SeaTunnelRow row) {
        try {
            return transformRow(row);
        } catch (ErrorDataTransformException e) {
            if (e.getErrorHandleWay() != null) {
                ErrorHandleWay errorHandleWay = e.getErrorHandleWay();
                if (errorHandleWay.allowSkipThisRow()) {
                    log.debug("Skip row due to error", e);
                    return null;
                }
                throw e;
            }
            if (rowErrorHandleWay.allowSkip()) {
                log.debug("Skip row due to error", e);
                return null;
            }
            throw e;
        }
    }

    /**
     * Outputs transformed row data.
     *
     * @param inputRow upstream input row data
     */
    protected abstract R transformRow(SeaTunnelRow inputRow);

    protected abstract TableSchema transformTableSchema();

    protected abstract TableIdentifier transformTableIdentifier();
}
