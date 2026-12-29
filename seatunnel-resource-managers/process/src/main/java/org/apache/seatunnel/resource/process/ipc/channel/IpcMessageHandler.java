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

package org.apache.seatunnel.resource.process.ipc.channel;

/**
 * Handles the typed payload of one command after routing and ownership checks.
 *
 * @param <RequestT> decoded request type
 * @param <ResponseT> reply type shared with the caller
 */
@FunctionalInterface
public interface IpcMessageHandler<RequestT, ResponseT> {
    /**
     * Processes an accepted request on its dispatch lane.
     *
     * @param payload decoded command argument
     * @return the response or {@code null} for a void acknowledgement
     * @throws Exception if validation or execution fails, producing a failure reply
     */
    ResponseT handle(RequestT payload) throws Exception;
}
