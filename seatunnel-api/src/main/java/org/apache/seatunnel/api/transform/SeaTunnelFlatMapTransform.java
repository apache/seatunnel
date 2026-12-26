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
package org.apache.seatunnel.api.transform;

import java.util.Collections;
import java.util.List;

public interface SeaTunnelFlatMapTransform<T> extends SeaTunnelTransform<T> {

    /**
     * Transform input data to {@link this#getProducedCatalogTable().getSeaTunnelRowType()} types
     * data.
     *
     * @param row the data need be transformed.
     * @return transformed data.
     */
    List<T> flatMap(T row);

    /**
     * Emits the rows this transform still holds back.
     *
     * <p>A transform that processes rows in batches may keep input rows until it has enough of them
     * and return an empty list from {@link #flatMap(Object)} meanwhile. The engine calls this
     * method before a checkpoint barrier is forwarded, when a flush signal passes the transform,
     * before a schema change event is applied and at the end of the input, so that held rows reach
     * the sink before any of those boundaries. Engines serialize flushing with row delivery. After
     * success the transform holds no rows. Each input table retains its row order; there is no
     * ordering guarantee across tables. Failure must propagate to the engine before the boundary is
     * acknowledged. Closing releases resources and must not be used to emit rows.
     *
     * <p>Transforms that emit every row from {@link #flatMap(Object)} keep the default, which
     * returns an empty list.
     *
     * @return the rows held back so far, in order within each input table; never {@code null}.
     */
    default List<T> flush() {
        return Collections.emptyList();
    }
}
