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

package org.apache.seatunnel.translation.spark.sink;

import org.apache.seatunnel.api.sink.DirtyRecordCollector;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.table.catalog.CatalogTable;

import org.apache.spark.sql.DataFrameWriter;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.streaming.DataStreamWriter;

class SparkSinkCompletionIT extends AbstractSparkSinkCompletionTest {
    @Override
    protected DataFrameWriter<Row> inject(
            DataFrameWriter<Row> writer,
            SeaTunnelSink<?, ?, ?, ?> sink,
            CatalogTable[] tables,
            String applicationId,
            DirtyRecordCollector collector) {
        return SparkSinkInjector.inject(writer, sink, tables, applicationId, 1, collector);
    }

    @Override
    protected DataStreamWriter<Row> inject(
            DataStreamWriter<Row> writer,
            SeaTunnelSink<?, ?, ?, ?> sink,
            CatalogTable[] tables,
            String applicationId,
            DirtyRecordCollector collector) {
        return SparkSinkInjector.inject(writer, sink, tables, applicationId, 1, collector);
    }
}
