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

import org.apache.seatunnel.api.table.type.SeaTunnelRow;

import java.io.Serializable;
import java.util.function.Function;

public abstract class SeaTunnelRowContainerGenerator
        implements Function<SeaTunnelRow, SeaTunnelRow>, Serializable {
    public static final SeaTunnelRowContainerGenerator REUSE_ROW =
            new SeaTunnelRowContainerGenerator() {
                @Override
                public SeaTunnelRow apply(SeaTunnelRow inputRow) {
                    return inputRow;
                }
            };

    /** Copies the field array and shares row options until either branch writes to them. */
    public static final SeaTunnelRowContainerGenerator COPY_ROW =
            new SeaTunnelRowContainerGenerator() {
                @Override
                public SeaTunnelRow apply(SeaTunnelRow inputRow) {
                    return inputRow.copy();
                }
            };
}
