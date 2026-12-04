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

package org.apache.seatunnel.engine.core.job;

/**
 * Produces archives for the packaged connector-upload transport. The core factory uses a plain
 * engine value when the class path contains no transport provider.
 */
public interface ConnectorJarFactory {
    /**
     * Creates an upload value without modifying the archive bytes.
     *
     * @param existingId the ID supplied by the caller, or null for a new archive
     * @param type connector-specific or common plugin
     * @param data nonempty archive contents
     * @param fileName original file name sent to the worker
     */
    ConnectorJar create(byte[] existingId, ConnectorJarType type, byte[] data, String fileName);
}
