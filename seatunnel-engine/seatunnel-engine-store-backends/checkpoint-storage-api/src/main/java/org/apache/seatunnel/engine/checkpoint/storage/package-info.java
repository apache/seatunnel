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

/**
 * Persistent pipeline checkpoint records exchanged with checkpoint storage plugins.
 *
 * <p>The local-file and HDFS plugins read a {@link
 * org.apache.seatunnel.engine.checkpoint.storage.PipelineState} from each checkpoint file using the
 * Protostuff runtime schema. Its fields hold the job ID, pipeline ID, checkpoint ID and the opaque
 * state bytes produced by the coordinator. Preserve their field numbers when evolving this record
 * so that existing checkpoints and savepoints remain readable.
 */
package org.apache.seatunnel.engine.checkpoint.storage;
