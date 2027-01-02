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

package org.apache.seatunnel.transform.calcite.udf;

/**
 * Marker for Calcite UDFs whose {@code eval} methods accept {@code null} arguments. By default the
 * generated code short-circuits a call to NULL when any argument is NULL; UDFs implementing this
 * interface are registered with a null-passthrough implementor instead, so every argument (null or
 * not) reaches {@code eval} and the function decides itself: propagate NULL, or reject the input
 * with an explicit error.
 *
 * <p>Implementations' eval methods must involve {@code byte[]} (as a parameter or return type) so
 * they are registered through {@link NullAwareBinaryScalarFunction}; the UDF itself decides for
 * each null argument whether to propagate NULL or reject the call with an explicit error.
 */
public interface NullAwareCalciteUdf extends CalciteUdf {}
