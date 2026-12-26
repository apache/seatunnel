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

package org.apache.seatunnel.format.json.debezium;

/**
 * How a Debezium connector encoded DECIMAL and NUMERIC columns, mirroring Debezium's {@code
 * decimal.handling.mode}. A textual JSON value is ambiguous on its own: {@code precise} mode emits
 * the base64 encoded unscaled bytes, {@code string} mode emits the decimal literal, and a
 * digits-only literal is also valid base64. The reader has to be told which one it receives.
 */
public enum DebeziumDecimalHandlingMode {
    /** Debezium default: base64 encoded unscaled bytes, scale taken from the column type. */
    PRECISE,
    /** JSON numbers. */
    DOUBLE,
    /** Decimal literals such as {@code "123.45"}. */
    STRING
}
