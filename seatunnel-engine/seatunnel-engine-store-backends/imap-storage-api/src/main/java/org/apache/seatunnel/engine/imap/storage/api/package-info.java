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
 * Map persistence SPI used by SeaTunnel 3.1.0 members and storage plugins.
 *
 * <p>The service descriptor is {@code
 * META-INF/services/org.apache.seatunnel.engine.imap.storage.api.IMapStorageFactory}. The built-in
 * file plugin retains its historical factory identifier {@code hdfs}, including when configured to
 * use a local filesystem. Its factory is selected independently of the checkpoint storage factory.
 *
 * <p>{@link org.apache.seatunnel.engine.imap.storage.api.ExpirableValue} carries an absolute
 * expiration time between a plugin and its caller. Each plugin owns the encoding of that metadata
 * in persistent storage.
 */
package org.apache.seatunnel.engine.imap.storage.api;
