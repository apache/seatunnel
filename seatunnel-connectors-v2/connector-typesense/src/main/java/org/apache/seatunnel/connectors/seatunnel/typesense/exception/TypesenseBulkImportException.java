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

package org.apache.seatunnel.connectors.seatunnel.typesense.exception;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.seatunnel.connectors.seatunnel.typesense.exception.TypesenseConnectorErrorCode.INSERT_DOC_ERROR;

public class TypesenseBulkImportException extends TypesenseConnectorException {

    private final List<Integer> failedDocumentIndexes;
    private final boolean retryable;

    public TypesenseBulkImportException(
            String message, List<Integer> failedDocumentIndexes, boolean retryable) {
        super(INSERT_DOC_ERROR, message);
        this.failedDocumentIndexes =
                Collections.unmodifiableList(new ArrayList<>(failedDocumentIndexes));
        this.retryable = retryable;
    }

    /**
     * Returns the zero-based indexes of confirmed rejections in the current request. An empty list
     * means the response could not be matched to the submitted documents.
     */
    public List<Integer> getFailedDocumentIndexes() {
        return failedDocumentIndexes;
    }

    /** Returns whether the writer may resubmit the documents at the reported indexes. */
    public boolean isRetryable() {
        return retryable;
    }
}
